//! Declarative provider manifest loader (`spec/providers/*.yaml`, `ADR 0003 §1`).
//!
//! - **Upstream callers:** `crate::engine` (`runtime`) startup/upsert, `acpd-ffi`, `acpd-daemon`.
//! - **Downstream callees:** `crate::providers::acp::wire::ConfigOption`, `crate::hub::AgentProviderKind`.

use std::collections::BTreeMap;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::acp::ConfigOption;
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
    /// using this manifest's declared slot category/id mappings.
    pub fn find_option_for_slot<'a>(
        &self,
        options: &'a [ConfigOption],
        slot: AgentConfigSlot,
    ) -> Option<&'a ConfigOption> {
        let matcher = match slot {
            AgentConfigSlot::Model => &self.config_slots.model,
            AgentConfigSlot::ThoughtLevel => &self.config_slots.thought_level,
            AgentConfigSlot::Speed => &self.config_slots.speed,
            AgentConfigSlot::Mode => &self.config_slots.mode,
            AgentConfigSlot::CollaborationMode => &self.config_slots.collaboration_mode,
        };
        options.iter().find(|opt| matcher.matches(opt))
    }

    /// Returns `true` when `stderr_line` matches any declared unauthenticated stderr regex.
    pub fn is_unauthenticated_stderr(&self, stderr_line: &str) -> bool {
        self.auth
            .unauthenticated_stderr_regexes
            .iter()
            .filter_map(|pat| regex::Regex::new(pat).ok())
            .any(|re| re.is_match(stderr_line))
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
    /// Returns `true` when `opt`'s category or id matches this slot case-insensitively.
    pub fn matches(&self, opt: &ConfigOption) -> bool {
        let cat = opt
            .category
            .as_deref()
            .map(|c| c.trim().to_lowercase())
            .unwrap_or_default();
        let id = opt.id.trim().to_lowercase();
        self.categories.iter().any(|c| c.to_lowercase() == cat)
            || self
                .ids
                .iter()
                .any(|candidate| candidate.to_lowercase() == id)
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
}
