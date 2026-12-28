//! Declarative provider manifest loader (`spec/providers/*.yaml`, `ADR 0003 §1`).
//!
//! - **Upstream callers:** `crate::engine` (`runtime`) startup/upsert, `acpd-ffi`, `acpd-daemon`.
//! - **Downstream callees:** `crate::providers::acp::wire::ConfigOption`, `crate::hub::AgentProviderKind`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::OnceLock;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::{ConfigOption, SessionNewResult};
use crate::error::{AcpdError, Result};
use crate::hub::AgentProviderKind;

/// Normalized configuration slots exposed across heterogeneous ACP agents (`spec/providers/*.yaml`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AgentConfigSlot {
    /// Active LLM model identifier selector.
    Model,
    /// Reasoning effort / thinking depth selector.
    ThoughtLevel,
    /// Latency vs. quality execution tier selector (e.g. Codex fast-mode).
    Speed,
    /// Permission / approval execution mode selector.
    Mode,
    /// Multi-agent or collaboration workflow mode selector.
    CollaborationMode,
}

/// Top-level declarative provider manifest loaded from `spec/providers/*.yaml` (`ADR 0003`).
///
/// Decouples external CLI spawn arguments, fallback binary paths, auth hints, and slot matchers
/// from compiled Rust runtime code so new ACP agents can be onboarded declaratively.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderManifest {
    /// Manifest schema version (currently fixed at `1`).
    pub schema_version: u32,
    /// Stable provider identifier (e.g. `"agy"`, `"codex"`, `"grok"`, `"custom-deepseek"`).
    pub id: String,
    /// Human-readable display name advertised in `node.inventory`.
    pub name: String,
    /// Provider family selector used for vendor-specific quirk adapters under `providers/`.
    pub provider_kind: AgentProviderKind,
    /// Whether this manifest ships as a first-party built-in provider profile.
    #[serde(default)]
    pub is_built_in: bool,
    /// CLI executable, arguments, environment templates, and connection timeout hints.
    pub launch: LaunchConfig,
    /// Platform-specific fallback binary directories searched if `command` is absent from `PATH`.
    #[serde(default)]
    pub fallback_search_paths: PlatformSearchPaths,
    /// Static capability overrides and ACP `initialize` client `_meta` hints.
    #[serde(default)]
    pub capabilities: ProviderCapabilities,
    /// Rules mapping provider-specific ACP `configOptions` into normalized [`AgentConfigSlot`]s.
    #[serde(default)]
    pub config_slots: ConfigSlotsConfig,
    /// Vendor extension RPC declarations (steering, goal control, quota strategy).
    #[serde(default)]
    pub extensions: ProviderExtensions,
    /// Authentication discovery and stderr unauthenticated/OAuth regex rules.
    #[serde(default)]
    pub auth: ProviderAuthConfig,
}

impl ProviderManifest {
    /// Resolves a normalized [`AgentConfigSlot`] against live ACP `configOptions`
    /// using this manifest's declared slot category/id mappings (falling back to standard
    /// defaults when a dynamically upserted manifest omits explicit slot matchers).
    pub fn find_option_for_slot<'a>(
        &self,
        options: &'a [ConfigOption],
        slot: AgentConfigSlot,
    ) -> Option<&'a ConfigOption> {
        self.config_slots.find_option(options, slot)
    }

    /// Returns `true` when `opt` belongs to `slot` under this manifest's declared slot rules.
    pub fn matches_slot(&self, opt: &ConfigOption, slot: AgentConfigSlot) -> bool {
        self.config_slots.matches_option(opt, slot)
    }

    /// Returns `true` when a raw config option ID maps to `slot` under this manifest's rules.
    pub fn matches_slot_id(&self, config_id: &str, slot: AgentConfigSlot) -> bool {
        self.config_slots.matches_id(config_id, slot)
    }

    /// Returns `true` when `method` is standard `session/update` or one of this manifest's
    /// declared `extensions.notification_aliases` (falling back to built-in Grok aliases if
    /// a dynamically upserted Grok manifest left `notification_aliases` empty).
    pub fn is_session_update_notification(&self, method: &str) -> bool {
        if method == "session/update" {
            return true;
        }
        if self
            .extensions
            .notification_aliases
            .iter()
            .any(|alias| alias == method)
        {
            return true;
        }
        self.extensions.notification_aliases.is_empty()
            && self.provider_kind == AgentProviderKind::Grok
            && crate::providers::grok::is_session_update_method(method)
    }

    /// Extracts the account/subscription tier label from `result._meta` using this manifest's
    /// declared `extensions.tier_meta_paths` (falling back to default paths when omitted).
    pub fn extract_tier_name(&self, result: &SessionNewResult) -> Option<String> {
        if self.extensions.tier_meta_paths.is_empty() {
            result.tier_name()
        } else {
            result.tier_name_with_paths(&self.extensions.tier_meta_paths)
        }
    }

    /// Returns the ordered list of goal-control RPC methods declared by this manifest
    /// (falling back to [`crate::providers::DEFAULT_GOAL_CONTROL_METHODS`]).
    pub fn goal_control_methods(&self) -> Vec<&str> {
        if self.extensions.goal_control_methods.is_empty() {
            crate::providers::DEFAULT_GOAL_CONTROL_METHODS.to_vec()
        } else {
            self.extensions
                .goal_control_methods
                .iter()
                .map(String::as_str)
                .collect()
        }
    }

    /// Pre-compiles `auth.unauthenticated_stderr_regexes` into a single [`regex::RegexSet`] for
    /// streaming stderr inspection without per-line regex recompilation.
    pub fn unauthenticated_stderr_regex_set(&self) -> Option<regex::RegexSet> {
        if self.auth.unauthenticated_stderr_regexes.is_empty() {
            return None;
        }
        if let Ok(set) = regex::RegexSet::new(&self.auth.unauthenticated_stderr_regexes) {
            return Some(set);
        }
        let valid: Vec<&str> = self
            .auth
            .unauthenticated_stderr_regexes
            .iter()
            .map(String::as_str)
            .filter(|pat| regex::Regex::new(pat).is_ok())
            .collect();
        (!valid.is_empty())
            .then(|| regex::RegexSet::new(valid).ok())
            .flatten()
    }

    /// Returns `true` when `stderr_line` matches any declared unauthenticated stderr regex.
    pub fn is_unauthenticated_stderr(&self, stderr_line: &str) -> bool {
        self.unauthenticated_stderr_regex_set()
            .is_some_and(|set| set.is_match(stderr_line))
    }
}

/// Process launch configuration for a provider CLI.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LaunchConfig {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env_templates: BTreeMap<String, String>,
    #[serde(default)]
    pub version_args: Vec<String>,
    #[serde(default)]
    pub auth_check_args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub login_command_hint: Option<String>,
    #[serde(default = "default_connect_timeout_secs")]
    pub connect_timeout_secs: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cold_start_connect_timeout_secs: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub custom_api_mode: Option<CustomApiModeConfig>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prewarm: Option<PrewarmConfig>,
}

fn default_connect_timeout_secs() -> u64 {
    25
}

/// Isolated custom API key / base URL launch mode (used by Antigravity).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CustomApiModeConfig {
    pub app_data_dir_flag: String,
    pub app_data_dir_name: String,
    pub settings_relative_path: String,
    pub settings_model_provider: String,
    #[serde(default)]
    pub env_templates: BTreeMap<String, String>,
    #[serde(default)]
    pub auth_check_args: Vec<String>,
}

/// Background package pre-warm and cache discovery configuration (used by Codex `npx`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrewarmConfig {
    pub binary_name_windows: String,
    pub binary_name_unix: String,
    #[serde(default)]
    pub npx_prewarm_args: Vec<String>,
    #[serde(default)]
    pub npx_cache_roots_windows: Vec<String>,
    #[serde(default)]
    pub npx_cache_roots_unix: Vec<String>,
}

/// Platform-specific fallback binary lookup path templates.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlatformSearchPaths {
    #[serde(default)]
    pub windows: Vec<String>,
    #[serde(default)]
    pub unix: Vec<String>,
}

/// Provider capability flags and `initialize` `_meta` hints.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ProviderCapabilities {
    #[serde(default)]
    pub supports_subscription_quota: bool,
    #[serde(default)]
    pub force_http_mcp: bool,
    #[serde(default)]
    pub extract_init_meta_commands: bool,
    #[serde(default)]
    pub sort_thought_levels_ascending: bool,
    #[serde(default)]
    pub client_initialize_meta: Value,
}

/// Match rules mapping raw ACP `configOptions` into a normalized slot.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SlotMatcher {
    #[serde(default)]
    pub categories: Vec<String>,
    #[serde(default)]
    pub ids: Vec<String>,
}

impl SlotMatcher {
    /// Returns `true` when this matcher declares neither categories nor IDs.
    pub fn is_empty(&self) -> bool {
        self.categories.is_empty() && self.ids.is_empty()
    }

    /// Returns `true` when `opt`'s category or id matches this slot case-insensitively.
    pub fn matches(&self, opt: &ConfigOption) -> bool {
        let cat = opt.category.as_deref().map(str::trim).unwrap_or("");
        let id = opt.id.trim();
        (!cat.is_empty() && self.categories.iter().any(|c| c.eq_ignore_ascii_case(cat)))
            || self
                .ids
                .iter()
                .any(|candidate| candidate.eq_ignore_ascii_case(id))
    }

    /// Returns `true` when a raw config option ID matches this slot's declared IDs or categories.
    pub fn matches_id(&self, config_id: &str) -> bool {
        let id = config_id.trim();
        if id.is_empty() {
            return false;
        }
        self.ids
            .iter()
            .any(|candidate| candidate.eq_ignore_ascii_case(id))
            || self
                .categories
                .iter()
                .any(|cat| cat.eq_ignore_ascii_case(id))
    }
}

/// Normalized configuration slot mappings for a provider.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigSlotsConfig {
    #[serde(default)]
    pub model: SlotMatcher,
    #[serde(default)]
    pub thought_level: SlotMatcher,
    #[serde(default)]
    pub speed: SlotMatcher,
    #[serde(default)]
    pub mode: SlotMatcher,
    #[serde(default)]
    pub collaboration_mode: SlotMatcher,
}

impl ConfigSlotsConfig {
    /// Canonical default slot matchers shared by built-in manifests and used as fallback when a
    /// dynamically upserted manifest omits explicit `config_slots`.
    pub fn standard_defaults() -> &'static Self {
        static DEFAULTS: OnceLock<ConfigSlotsConfig> = OnceLock::new();
        DEFAULTS.get_or_init(|| ConfigSlotsConfig {
            model: SlotMatcher {
                categories: vec!["model".to_string()],
                ids: vec!["model".to_string()],
            },
            thought_level: SlotMatcher {
                categories: vec!["thought_level".to_string()],
                ids: vec![
                    "thought_level".to_string(),
                    "reasoning_effort".to_string(),
                    "thinking_level".to_string(),
                ],
            },
            speed: SlotMatcher {
                categories: vec!["speed".to_string()],
                ids: vec![
                    "fast-mode".to_string(),
                    "fast_mode".to_string(),
                    "speed".to_string(),
                ],
            },
            mode: SlotMatcher {
                categories: vec!["mode".to_string()],
                ids: vec!["mode".to_string()],
            },
            collaboration_mode: SlotMatcher {
                categories: vec![
                    "collaboration_mode".to_string(),
                    "_collaboration_mode".to_string(),
                ],
                ids: vec!["collaboration_mode".to_string()],
            },
        })
    }

    fn raw_matcher(&self, slot: AgentConfigSlot) -> &SlotMatcher {
        match slot {
            AgentConfigSlot::Model => &self.model,
            AgentConfigSlot::ThoughtLevel => &self.thought_level,
            AgentConfigSlot::Speed => &self.speed,
            AgentConfigSlot::Mode => &self.mode,
            AgentConfigSlot::CollaborationMode => &self.collaboration_mode,
        }
    }

    /// Returns the effective [`SlotMatcher`] for `slot`, falling back to [`Self::standard_defaults`]
    /// when this config leaves `slot` empty.
    pub fn effective_matcher(&self, slot: AgentConfigSlot) -> &SlotMatcher {
        let local = self.raw_matcher(slot);
        if local.is_empty() {
            Self::standard_defaults().raw_matcher(slot)
        } else {
            local
        }
    }

    /// Returns `true` when `opt` matches `slot`.
    pub fn matches_option(&self, opt: &ConfigOption, slot: AgentConfigSlot) -> bool {
        self.effective_matcher(slot).matches(opt)
    }

    /// Returns `true` when a raw config ID matches `slot`.
    pub fn matches_id(&self, config_id: &str, slot: AgentConfigSlot) -> bool {
        self.effective_matcher(slot).matches_id(config_id)
    }

    /// Finds the first [`ConfigOption`] matching `slot`.
    pub fn find_option<'a>(
        &self,
        options: &'a [ConfigOption],
        slot: AgentConfigSlot,
    ) -> Option<&'a ConfigOption> {
        let matcher = self.effective_matcher(slot);
        options.iter().find(|opt| matcher.matches(opt))
    }
}

/// Provider-specific ACP RPC extensions and quota retrieval strategy.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProviderExtensions {
    #[serde(default)]
    pub goal_control_methods: Vec<String>,
    #[serde(default = "default_steer_method")]
    pub default_steer_method: String,
    #[serde(default)]
    pub background_tool_names: Vec<String>,
    #[serde(default)]
    pub incoming_client_rpcs: Vec<String>,
    #[serde(default)]
    pub notification_aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_strategy: Option<QuotaStrategy>,
    #[serde(default)]
    pub cli_logout_args: Vec<String>,
    #[serde(default)]
    pub tier_meta_paths: Vec<String>,
    /// Provider-specific compaction strategy (native RPC, env override key, slash fallback) (`ADR 0004`).
    #[serde(default)]
    pub compaction: CompactionProviderConfig,
}

/// Declarative provider compaction adapter hints (`spec/providers/*.yaml`, `ADR 0004`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionProviderConfig {
    /// Optional native ACP RPC method for manual compaction (e.g. `"session/compact"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rpc_method: Option<String>,
    /// Optional environment variable forwarded to configure the provider's native auto-compact ceiling
    /// (e.g. `"AGY_CLI_AUTO_COMPACT_OVERRIDE"` for Antigravity, `"CLAUDE_CODE_AUTO_COMPACT_WINDOW"` for Claude).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auto_compact_env_var: Option<String>,
    /// Whether `auto_compact_env_var` natively accepts percentage values (e.g. `"25%"`).
    #[serde(default)]
    pub env_supports_percent: bool,
    /// Fallback slash prompt command when native compaction RPC is unavailable or unsupported.
    #[serde(default = "default_compact_slash_command")]
    pub slash_command: String,
}

impl Default for CompactionProviderConfig {
    fn default() -> Self {
        Self {
            rpc_method: None,
            auto_compact_env_var: None,
            env_supports_percent: false,
            slash_command: default_compact_slash_command(),
        }
    }
}

fn default_compact_slash_command() -> String {
    "/compact".to_string()
}

fn default_steer_method() -> String {
    "_session/steering".to_string()
}

/// Declarative strategy for zero-token subscription quota inspection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum QuotaStrategy {
    CliJson {
        args: Vec<String>,
        timeout_secs: u64,
    },
    AcpPrompt {
        prompt: String,
        timeout_secs: u64,
    },
    AcpExtensionRpc {
        primary_method: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        account_info_method: Option<String>,
        timeout_secs: u64,
    },
}

/// Provider authentication detection and stderr parsing rules.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ProviderAuthConfig {
    #[serde(default)]
    pub acp_method_ids: Vec<String>,
    #[serde(default)]
    pub local_auth_env_vars: Vec<String>,
    #[serde(default)]
    pub local_auth_files: Vec<String>,
    #[serde(default)]
    pub unauthenticated_stderr_regexes: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oauth_stderr: Option<OAuthStderrConfig>,
}

/// Headless OAuth / device-code stderr parser configuration (used by Grok Build).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OAuthStderrConfig {
    pub url_regex: String,
    #[serde(default)]
    pub allowed_host_suffixes: Vec<String>,
    #[serde(default)]
    pub allowed_path_substrings: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_code_trigger_phrase: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub device_code_regex: Option<String>,
    #[serde(default)]
    pub headless_auth_meta: Value,
}

/// Parses and validates a [`ProviderManifest`] from a YAML string.
pub fn load_provider_manifest_str(yaml: &str, source_name: &str) -> Result<ProviderManifest> {
    let manifest: ProviderManifest =
        serde_yaml::from_str(yaml).map_err(|source| AcpdError::Yaml {
            path: source_name.to_string(),
            source,
        })?;
    validate_manifest(&manifest, source_name)?;
    Ok(manifest)
}

/// Loads and validates a single [`ProviderManifest`] YAML file from disk.
pub fn load_provider_manifest(path: &Path) -> Result<ProviderManifest> {
    let raw = std::fs::read_to_string(path).map_err(|source| AcpdError::Io {
        path: path.to_path_buf(),
        source,
    })?;
    load_provider_manifest_str(&raw, &path.display().to_string())
}

/// Loads all `.yaml` / `.yml` provider manifests from `dir`, sorted deterministically by `id`.
pub fn load_providers_from_dir(dir: &Path) -> Result<Vec<ProviderManifest>> {
    let entries = std::fs::read_dir(dir).map_err(|source| AcpdError::Io {
        path: dir.to_path_buf(),
        source,
    })?;
    let mut manifests = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|source| AcpdError::Io {
            path: dir.to_path_buf(),
            source,
        })?;
        let path = entry.path();
        let is_yaml = matches!(
            path.extension().and_then(|ext| ext.to_str()),
            Some("yaml" | "yml")
        );
        if is_yaml {
            manifests.push(load_provider_manifest(&path)?);
        }
    }
    manifests.sort_by(|a, b| a.id.cmp(&b.id));
    Ok(manifests)
}

fn validate_manifest(manifest: &ProviderManifest, source_name: &str) -> Result<()> {
    if manifest.schema_version != 1 {
        return Err(AcpdError::InvalidManifest {
            path: source_name.to_string(),
            message: format!(
                "unsupported schema_version {} (expected 1)",
                manifest.schema_version
            ),
        });
    }
    if manifest.id.trim().is_empty() {
        return Err(AcpdError::InvalidManifest {
            path: source_name.to_string(),
            message: "id must not be empty".to_string(),
        });
    }
    if manifest.launch.command.trim().is_empty() {
        return Err(AcpdError::InvalidManifest {
            path: source_name.to_string(),
            message: "launch.command must not be empty".to_string(),
        });
    }
    for pat in &manifest.auth.unauthenticated_stderr_regexes {
        if let Err(err) = regex::Regex::new(pat) {
            return Err(AcpdError::InvalidManifest {
                path: source_name.to_string(),
                message: format!(
                    "invalid auth.unauthenticated_stderr_regexes pattern {pat:?}: {err}"
                ),
            });
        }
    }
    if let Some(ref oauth) = manifest.auth.oauth_stderr {
        if let Err(err) = regex::Regex::new(&oauth.url_regex) {
            return Err(AcpdError::InvalidManifest {
                path: source_name.to_string(),
                message: format!(
                    "invalid auth.oauth_stderr.url_regex {:?}: {err}",
                    oauth.url_regex
                ),
            });
        }
        if let Some(ref code_re) = oauth.device_code_regex {
            if let Err(err) = regex::Regex::new(code_re) {
                return Err(AcpdError::InvalidManifest {
                    path: source_name.to_string(),
                    message: format!(
                        "invalid auth.oauth_stderr.device_code_regex {code_re:?}: {err}"
                    ),
                });
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::acp::ConfigOptionChoice;

    fn providers_dir() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("spec")
            .join("providers")
    }

    #[test]
    fn loads_all_builtin_provider_manifests() {
        let providers =
            load_providers_from_dir(&providers_dir()).expect("should load spec/providers/*.yaml");
        let ids: Vec<&str> = providers.iter().map(|p| p.id.as_str()).collect();
        assert_eq!(ids, vec!["agy", "codex", "grok"]);

        let agy = &providers[0];
        assert_eq!(agy.launch.command, "agy");
        assert!(agy.capabilities.force_http_mcp);
        assert!(agy.launch.custom_api_mode.is_some());

        let codex = &providers[1];
        assert_eq!(codex.launch.command, "npx");
        assert_eq!(codex.launch.cold_start_connect_timeout_secs, Some(120));
        assert!(codex.launch.prewarm.is_some());

        let grok = &providers[2];
        assert_eq!(grok.launch.command, "grok");
        assert!(grok.capabilities.extract_init_meta_commands);
        assert!(grok.capabilities.sort_thought_levels_ascending);
        let rpcs = &grok.extensions.incoming_client_rpcs;
        assert!(rpcs.iter().any(|m| m == "_x.ai/ask_user_question"));
        assert!(grok.auth.oauth_stderr.is_some());
    }

    #[test]
    fn resolves_config_option_slots_from_manifest() {
        let providers =
            load_providers_from_dir(&providers_dir()).expect("should load spec/providers/*.yaml");
        let codex = &providers[1];
        let options = vec![
            ConfigOption {
                id: "reasoning_effort".to_string(),
                name: "Reasoning Effort".to_string(),
                category: None,
                description: None,
                option_type: "select".to_string(),
                current_value: "high".to_string(),
                options: vec![ConfigOptionChoice {
                    value: "high".to_string(),
                    name: "High".to_string(),
                    description: None,
                    group: None,
                }],
            },
            ConfigOption {
                id: "fast-mode".to_string(),
                name: "Speed".to_string(),
                category: Some("speed".to_string()),
                description: None,
                option_type: "select".to_string(),
                current_value: "off".to_string(),
                options: vec![],
            },
        ];

        let thought = codex
            .find_option_for_slot(&options, AgentConfigSlot::ThoughtLevel)
            .expect("matches reasoning_effort");
        assert_eq!(thought.id, "reasoning_effort");

        let speed = codex
            .find_option_for_slot(&options, AgentConfigSlot::Speed)
            .expect("matches fast-mode");
        assert_eq!(speed.id, "fast-mode");
    }

    #[test]
    fn builtin_manifests_unauthenticated_stderr_ignores_author_and_catches_real_auth_errors() {
        let providers =
            load_providers_from_dir(&providers_dir()).expect("should load spec/providers/*.yaml");
        for provider in &providers {
            for benign in [
                "Missing required field authorityNodeId",
                "Unknown author metadata field",
                "Co-Authored-By: Test <test@example.com>",
                "Non-authoritative replica warning",
            ] {
                assert!(
                    !provider.is_unauthenticated_stderr(benign),
                    "provider {} misclassified benign stderr line as unauthenticated: {benign}",
                    provider.id
                );
            }
            for real_auth in [
                "HTTP 401 Unauthorized",
                "Error: authentication required",
                "User is not logged in",
                "Please sign in to continue",
            ] {
                assert!(
                    provider.is_unauthenticated_stderr(real_auth),
                    "provider {} failed to classify real auth stderr line: {real_auth}",
                    provider.id
                );
            }
        }
    }

    #[test]
    fn provider_manifest_sot_helpers_respect_custom_slots_aliases_tiers_and_goals() {
        let yaml = r#"
schema_version: 1
id: custom_vendor
name: Custom Vendor
provider_kind: custom
launch:
  command: custom-cli
config_slots:
  model:
    ids: ["vendor_model"]
    categories: ["llm"]
  thought_level:
    ids: ["vendor_effort"]
extensions:
  notification_aliases:
    - _vendor/session/update
  tier_meta_paths: ["vendorPlan.tierLabel"]
  goal_control_methods: ["_vendor/goal"]
auth:
  unauthenticated_stderr_regexes:
    - "(?i)\\bvendor_auth_expired\\b"
"#;
        let manifest = load_provider_manifest_str(yaml, "custom.yaml").expect("valid manifest");
        assert!(manifest.is_session_update_notification("session/update"));
        assert!(manifest.is_session_update_notification("_vendor/session/update"));
        assert!(!manifest.is_session_update_notification("_other/session/update"));
        assert_eq!(manifest.goal_control_methods(), vec!["_vendor/goal"]);
        assert!(manifest.matches_slot_id("vendor_model", AgentConfigSlot::Model));
        assert!(manifest.matches_slot_id("vendor_effort", AgentConfigSlot::ThoughtLevel));
        assert!(manifest.is_unauthenticated_stderr("fatal: vendor_auth_expired"));
        assert!(!manifest.is_unauthenticated_stderr("missing authorityNodeId"));

        let sess = crate::acp::SessionNewResult {
            session_id: "s1".to_string(),
            config_options: Vec::new(),
            models: None,
            modes: None,
            meta: Some(serde_json::json!({
                "vendorPlan": { "tierLabel": "Vendor Pro" }
            })),
        };
        assert_eq!(
            manifest.extract_tier_name(&sess).as_deref(),
            Some("Vendor Pro")
        );

        let bad_regex_yaml = yaml.replace(r"\\bvendor_auth_expired\\b", "[unclosed");
        assert_ne!(bad_regex_yaml, yaml);
        assert!(load_provider_manifest_str(&bad_regex_yaml, "bad.yaml").is_err());
    }
}
