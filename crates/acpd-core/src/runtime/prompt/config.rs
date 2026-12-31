//! Turn-boundary ACP config option application (`ADR 0002`, Layer 1).
//!
//! # Callers (upstream)
//! - `crate::runtime::prompt::turn` (`run_prompt_turn`)
//! - `crate::runtime::prompt::settlement` (`settle_turn_result`)
//!
//! # Callees (downstream)
//! - `crate::client::AcpClient` (`set_config_option`, `set_model`, `set_mode`)
//! - `crate::runtime::AcpdEngine` (`push_ops_and_maybe_flush`)

use std::collections::BTreeMap;

use crate::now_rfc3339;
use crate::runtime::AcpdEngine;

impl AcpdEngine {
    /// Applies a map of `(configId -> value)` overrides onto a live ACP session cleanly
    /// at a turn boundary without disrupting running turns (ADR-0002).
    pub(super) async fn apply_config_map_for_turn(
        &self,
        session_id: &str,
        client: &crate::client::AcpClient,
        acp_sid: &str,
        overrides: &BTreeMap<String, String>,
    ) {
        let bypass_mode_id = self
            .inner
            .config
            .host_policy
            .bypass_permissions_mode_id
            .as_str();
        let rpc_timeout = self.inner.config.runtime.timeouts.control_rpc;
        for (config_id, value) in overrides {
            if config_id == "mode" && value == bypass_mode_id {
                let mut map = self.inner.sessions.lock().await;
                if let Some(sess) = map.get_mut(session_id) {
                    sess.bypass_permissions = true;
                    sess.state.header.current_mode_id = Some(bypass_mode_id.to_string());
                }
                continue;
            }
            let set_res = match tokio::time::timeout(
                rpc_timeout,
                client.set_config_option(acp_sid, config_id, value),
            )
            .await
            {
                Ok(r) => r,
                Err(_) => continue,
            };
            match set_res {
                Ok(res) => {
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        if sess.deferred_config_updates.get(config_id) == Some(value) {
                            sess.deferred_config_updates.remove(config_id);
                        }
                        let now = now_rfc3339();
                        let ops = sess.state.apply_update(
                            &crate::acp::ParsedSessionUpdate::ConfigOptionUpdate {
                                config_options: res.config_options,
                            },
                            &now,
                        );
                        self.push_ops_and_maybe_flush(sess, ops);
                    }
                }
                Err(err) if err.is_method_not_found() => {
                    if config_id == "model" {
                        let _ = tokio::time::timeout(rpc_timeout, client.set_model(acp_sid, value))
                            .await;
                    } else if config_id == "mode" {
                        let _ = tokio::time::timeout(rpc_timeout, client.set_mode(acp_sid, value))
                            .await;
                    }
                    let mut map = self.inner.sessions.lock().await;
                    if let Some(sess) = map.get_mut(session_id) {
                        if sess.deferred_config_updates.get(config_id) == Some(value) {
                            sess.deferred_config_updates.remove(config_id);
                        }
                    }
                }
                Err(_) => {}
            }
        }
    }
}
