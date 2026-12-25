//! Centralized operational configuration and injectable host policy (`ADR 0003` / `AGENTS.md §3`).
//!
//! - **Upstream callers:** `acpd-ffi`, `acpd-daemon`, SDK hosts, and `acpd-core::engine` (`runtime`).
//! - **Downstream callees:** `crate::hub::BranchReturnPolicy` and `std` only.

mod host_policy;
mod runtime;

pub use host_policy::HostPolicy;
pub use runtime::{
    BranchLimits, IdleReaperConfig, McpProtocolConfig, RuntimeConfig, RuntimeLimits,
    TelemetryConfig, TimeoutBudget,
};

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hub::BranchReturnPolicy;

    #[test]
    fn runtime_config_defaults_match_documented_budgets() {
        let cfg = RuntimeConfig::default();
        assert_eq!(cfg.branch_limits.max_fanout_depth, 1);
        assert_eq!(cfg.branch_limits.max_fanout_targets, 10);
        assert_eq!(
            cfg.branch_limits.ephemeral_summary_max_transcript_chars,
            12_000
        );
        assert_eq!(cfg.limits.max_delegation_depth, 5);
        assert_eq!(cfg.timeouts.summary_fork.as_millis(), 20_000);
        assert_eq!(cfg.timeouts.summary_ephemeral.as_millis(), 25_000);
        assert!(cfg.idle_reaper.enabled);
        assert_eq!(cfg.idle_reaper.sweep_interval.as_secs(), 60);
        assert_eq!(cfg.idle_reaper.idle_disconnect_ttl.as_secs(), 30 * 60);
        assert_eq!(cfg.idle_reaper.idle_evict_ttl.as_secs(), 60 * 60);
        assert_eq!(cfg.idle_reaper.max_recent_interventions, 64);
    }

    #[test]
    fn polyglot_and_minimal_host_policies_decouple_sdk_defaults() {
        let pg = HostPolicy::polyglot();
        assert!(pg.is_tool_always_forbidden("polyglot_branch_fanout"));
        assert!(pg.is_tool_always_forbidden("update_plan"));
        assert!(pg.is_tool_allowed_in_readonly("polyglot_list_sessions"));
        assert!(pg.is_tool_allowed_in_readonly("polyglot_branch_peek"));
        assert!(pg.is_tool_forbidden_in_readonly("polyglot_delete_session"));
        assert!(pg.should_strip_branch_mcp("polyglot_plan", ""));
        assert!(
            pg.should_scope_mcp_to_branch("polyglot_app", "http://127.0.0.1:4100/mcp/sessions/s1")
        );

        let minimal = HostPolicy::minimal();
        assert!(!minimal.is_tool_allowed_in_readonly("polyglot_list_sessions"));
        assert!(!minimal.should_strip_branch_mcp("polyglot_plan", ""));
        assert!(!minimal.should_scope_mcp_to_branch("polyglot_app", "http://127.0.0.1:4100/mcp"));

        let directive =
            pg.build_branch_context_directive("sess-1", "br-1", BranchReturnPolicy::Manual, true);
        assert!(directive.contains("polyglot_branch_context"));
        assert!(directive.contains("polyglot_branch_return"));
        assert!(directive.contains("read_only=\"true\""));
        assert!(directive.contains(&pg.readonly_workspace_note));

        let shared_bypass = pg.build_branch_context_directive_with_workspace(
            "sess-1",
            "br-2",
            BranchReturnPolicy::Manual,
            false,
            false,
        );
        assert!(shared_bypass.contains("read_only=\"false\""));
        assert!(shared_bypass.contains(&pg.shared_workspace_bypass_note));

        let worktree_bypass = pg.build_branch_context_directive_with_workspace(
            "sess-1",
            "br-3",
            BranchReturnPolicy::Manual,
            false,
            true,
        );
        assert!(worktree_bypass.contains("read_only=\"false\""));
        assert!(worktree_bypass.contains(&pg.worktree_workspace_note));
    }
}
