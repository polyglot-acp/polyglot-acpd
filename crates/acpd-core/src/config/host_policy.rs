//! Injectable host-application policy decoupling Polyglot-specific conventions from `acpd-core`
//! (`ADR 0003 §2`, `ADR 0007 §2`).
//!
//! By moving Polyglot MCP server names, read-only tool allowlists, XML context wrapper tags, and
//! branch system directives into [`HostPolicy`], third-party SDK consumers can embed `acpd-core`
//! with [`HostPolicy::minimal()`] or supply their own host rules without modifying runtime code.

use crate::hub::BranchReturnPolicy;
use crate::mcp::{build_core_tool_definitions, standard_extension_tool_catalog};

use super::McpProtocolConfig;

/// Host-injected behavioral policy governing side-branch permissions, MCP sanitization, and
/// context-wrapping conventions (`ADR 0003 §2`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostPolicy {
    /// Synthetic ACP mode identifier signaling that permission prompts should be bypassed.
    pub bypass_permissions_mode_id: String,
    /// Normalized tool names unconditionally rejected inside any side branch (e.g. nested fan-out
    /// or global mainline plan mutation).
    pub always_forbidden_branch_tools: Vec<String>,
    /// Normalized MCP tool names explicitly denied inside read-only side branches even if an
    /// upstream agent classifies them with a benign tool kind.
    pub readonly_forbidden_mcp_tools: Vec<String>,
    /// Normalized read-only host MCP tool names explicitly allowed inside read-only side branches
    /// even when an upstream ACP server reports `kind: "execute"` or `"other"`.
    pub readonly_allowed_mcp_tools: Vec<String>,
    /// Lowercase MCP server name fragments stripped unconditionally from all side branches.
    pub stripped_branch_mcp_server_fragments: Vec<String>,
    /// Lowercase URL path fragments whose MCP servers are stripped unconditionally from all side branches.
    pub stripped_branch_mcp_url_fragments: Vec<String>,
    /// Lowercase exact MCP server names stripped from read-only side branches (e.g. first-party
    /// `polyglot_browser` / `polyglot_computer_use`). Third-party servers should use explicit
    /// `allowInReadonlyBranch` / `stripInBranch` descriptor flags instead of substring matching.
    pub readonly_stripped_mcp_server_names: Vec<String>,
    /// Lowercase MCP server names whose URLs should be rewritten to append `/branches/<branchId>`.
    pub branch_scoped_mcp_server_names: Vec<String>,
    /// Lowercase URL path fragments identifying host MCP routes that require `/branches/<branchId>` scoping.
    pub branch_scoped_mcp_url_fragments: Vec<String>,
    /// XML wrapper tag used when injecting side-branch identity and rules into system/prompt context.
    pub branch_context_tag: String,
    /// XML wrapper tag used when injecting cross-provider mainline handoff context.
    pub handoff_context_tag: String,
    /// XML wrapper tag used when wrapping cross-turn quoted passages in user prompts.
    pub quote_tag: String,
    /// System directive injected for single-round direct-return side branches.
    pub direct_branch_directive: String,
    /// System directive injected for interactive multi-turn side branches (manual or autonomous return).
    pub interactive_branch_directive: String,
    /// Workspace guard note appended to side-branch directives in read-only mode.
    pub readonly_workspace_note: String,
    /// Workspace guard note appended to side-branch directives in isolated worktree mode.
    pub worktree_workspace_note: String,
    /// Workspace guard note appended to side-branch directives when permissions are bypassed without an isolated worktree.
    pub shared_workspace_bypass_note: String,
    /// Natural-voice summarization prompt used on Path A (`session/fork`) landings.
    pub branch_summary_prompt: String,
    /// Natural-voice summarization instruction prefix used on Path B (`session/new`) transcript landings.
    pub ephemeral_summary_prompt_intro: String,
    /// Template for stale-mainline prefix injected on branch follow-ups; `{turns}` is replaced with the turn delta.
    pub stale_mainline_prefix_template: String,
}

impl Default for HostPolicy {
    fn default() -> Self {
        Self::polyglot()
    }
}

impl HostPolicy {
    /// First-party Polyglot host policy matching ADR 0007 and `polyglot_app` MCP conventions.
    ///
    /// Read-only MCP tool allow/deny lists are derived directly from the canonical core tool
    /// registry ([`build_core_tool_definitions`]) and standard host extension catalog
    /// ([`standard_extension_tool_catalog`]) via [`crate::mcp::McpToolAnnotations::read_only_hint`],
    /// preserving only the explicit protocol exception `polyglot_branch_return` (matching
    /// `mcp::router::enforce_core_protocol_guards`).
    pub fn polyglot() -> Self {
        let always_forbidden_branch_tools = vec![
            "polyglot_branch_fanout".to_string(),
            "update_plan".to_string(),
            "polyglot_plan".to_string(),
        ];
        // Protocol exception: read-only side branches may invoke `polyglot_branch_return` to
        // autonomously land their exploration conclusion back onto mainline.
        const READONLY_ALLOWED_PROTOCOL_EXCEPTIONS: &[&str] = &["polyglot_branch_return"];

        let mut readonly_allowed_mcp_tools = Vec::new();
        let mut readonly_forbidden_mcp_tools = Vec::new();
        let canonical_tools = build_core_tool_definitions(&McpProtocolConfig::default())
            .into_iter()
            .chain(standard_extension_tool_catalog().into_values());
        for tool in canonical_tools {
            let name = tool.name.to_ascii_lowercase();
            if always_forbidden_branch_tools.iter().any(|t| t == &name) {
                continue;
            }
            if tool.annotations.read_only_hint
                || READONLY_ALLOWED_PROTOCOL_EXCEPTIONS.contains(&name.as_str())
            {
                if !readonly_allowed_mcp_tools.iter().any(|t| t == &name) {
                    readonly_allowed_mcp_tools.push(name);
                }
            } else if !readonly_forbidden_mcp_tools.iter().any(|t| t == &name) {
                readonly_forbidden_mcp_tools.push(name);
            }
        }

        Self {
            bypass_permissions_mode_id: "bypass-permissions".to_string(),
            always_forbidden_branch_tools,
            readonly_forbidden_mcp_tools,
            readonly_allowed_mcp_tools,
            stripped_branch_mcp_server_fragments: vec![
                "polyglot_plan".to_string(),
                "polyglot-plan".to_string(),
            ],
            stripped_branch_mcp_url_fragments: vec!["/plan/".to_string(), "/plan".to_string()],
            readonly_stripped_mcp_server_names: vec![
                "polyglot_browser".to_string(),
                "polyglot-browser".to_string(),
                "polyglot_computer_use".to_string(),
                "polyglot-computer-use".to_string(),
            ],
            branch_scoped_mcp_server_names: vec![
                "polyglot_app".to_string(),
                "polyglot-app".to_string(),
            ],
            branch_scoped_mcp_url_fragments: vec!["/mcp/sessions/".to_string()],
            branch_context_tag: "polyglot_branch_context".to_string(),
            handoff_context_tag: "polyglot_handoff_context".to_string(),
            quote_tag: "polyglot_quote".to_string(),
            direct_branch_directive: "Your single-turn reply will automatically return directly to `main`; do not call `polyglot_branch_return` redundantly. Work autonomously and list any open questions briefly at the end.".to_string(),
            interactive_branch_directive: "You are working in an isolated Polyglot side branch (`sessionId` and `branchId` above). The user can follow up interactively or merge manually, and you may call `polyglot_branch_peek` on demand for recent mainline updates or sibling perspectives, or call `polyglot_branch_return` autonomously when your conclusion is ready to land onto `main` (passing a concise 1–2 sentence `summary` in your own voice if summarizing multi-turn exploration, or omitting `summary` for direct verbatim return).".to_string(),
            readonly_workspace_note: "Read-only workspace mode: do not attempt file edits or shell/execute commands (shell execution is denied by read-only permission policy; use read/search/MCP tools instead).".to_string(),
            worktree_workspace_note: "Isolated Git worktree mode: workspace writes are scoped to this branch's worktree.".to_string(),
            shared_workspace_bypass_note: "Shared workspace mode (permissions bypassed): tools, shell, and file writes are enabled in the shared workspace; avoid conflicting edits with mainline or sibling branches.".to_string(),
            branch_summary_prompt: "Summarize your exploration and final conclusion from this side branch in 1–2 concise, natural sentences in your own voice (matching the language of our conversation) so it can be merged back into the main thread. Do not use templates, headers, bullet wrappers, or meta-commentary; state the takeaway directly.".to_string(),
            ephemeral_summary_prompt_intro: "Below is the transcript of a side-branch exploration you completed. Summarize the key findings and final conclusion in 1–2 concise, natural sentences in your own voice (matching the language of the transcript) so it can be merged back into the main thread. Do not use templates, headers, bullet wrappers, or meta-commentary; state the takeaway directly.".to_string(),
            stale_mainline_prefix_template: "[Polyglot Branch Context: mainline +{turns} turns since fork; call polyglot_branch_peek if needed]".to_string(),
        }
    }

    /// Host-neutral minimal policy for third-party SDK consumers with zero Polyglot-specific names.
    pub fn minimal() -> Self {
        Self {
            bypass_permissions_mode_id: "bypass-permissions".to_string(),
            always_forbidden_branch_tools: Vec::new(),
            readonly_forbidden_mcp_tools: Vec::new(),
            readonly_allowed_mcp_tools: Vec::new(),
            stripped_branch_mcp_server_fragments: Vec::new(),
            stripped_branch_mcp_url_fragments: Vec::new(),
            readonly_stripped_mcp_server_names: Vec::new(),
            branch_scoped_mcp_server_names: Vec::new(),
            branch_scoped_mcp_url_fragments: Vec::new(),
            branch_context_tag: "branch_context".to_string(),
            handoff_context_tag: "handoff_context".to_string(),
            quote_tag: "quote".to_string(),
            direct_branch_directive: "Your single-turn reply will return directly to the main thread. Work autonomously and list any open questions briefly at the end.".to_string(),
            interactive_branch_directive: "You are working in an isolated side branch (`sessionId` and `branchId` above). Focus on your branch exploration without mutating the main thread.".to_string(),
            readonly_workspace_note: "Read-only workspace mode: do not attempt file edits or shell/execute commands (shell execution is denied by read-only permission policy; use read/search/MCP tools instead).".to_string(),
            worktree_workspace_note: "Isolated Git worktree mode: workspace writes are scoped to this branch's worktree.".to_string(),
            shared_workspace_bypass_note: "Shared workspace mode (permissions bypassed): tools, shell, and file writes are enabled in the shared workspace; avoid conflicting edits with mainline or sibling branches.".to_string(),
            branch_summary_prompt: "Summarize your exploration and final conclusion from this side branch in 1–2 concise, natural sentences in your own voice (matching the language of our conversation) so it can be merged back into the main thread. Do not use templates, headers, bullet wrappers, or meta-commentary; state the takeaway directly.".to_string(),
            ephemeral_summary_prompt_intro: "Below is the transcript of a side-branch exploration you completed. Summarize the key findings and final conclusion in 1–2 concise, natural sentences in your own voice (matching the language of the transcript) so it can be merged back into the main thread. Do not use templates, headers, bullet wrappers, or meta-commentary; state the takeaway directly.".to_string(),
            stale_mainline_prefix_template: "[Branch Context: mainline +{turns} turns since fork]".to_string(),
        }
    }

    /// Returns true if `normalized_tool` is unconditionally forbidden inside side branches.
    pub fn is_tool_always_forbidden(&self, normalized_tool: &str) -> bool {
        self.always_forbidden_branch_tools
            .iter()
            .any(|t| t == normalized_tool)
    }

    /// Returns true if `normalized_tool` is explicitly forbidden in read-only side branches.
    pub fn is_tool_forbidden_in_readonly(&self, normalized_tool: &str) -> bool {
        self.readonly_forbidden_mcp_tools
            .iter()
            .any(|t| t == normalized_tool)
    }

    /// Returns true if `normalized_tool` is explicitly allowlisted in read-only side branches.
    pub fn is_tool_allowed_in_readonly(&self, normalized_tool: &str) -> bool {
        self.readonly_allowed_mcp_tools
            .iter()
            .any(|t| t == normalized_tool)
    }

    /// Returns true if `normalized_tool` is named in any policy rule (used when extracting tool
    /// identifiers from free-form ACP permission titles like `"Call polyglot_branch_return"`).
    pub fn is_known_policy_tool(&self, normalized_tool: &str) -> bool {
        self.is_tool_always_forbidden(normalized_tool)
            || self.is_tool_forbidden_in_readonly(normalized_tool)
            || self.is_tool_allowed_in_readonly(normalized_tool)
    }

    /// Returns true if an MCP server should be stripped from all side branches.
    pub fn should_strip_branch_mcp(&self, name_lower: &str, url_lower: &str) -> bool {
        self.stripped_branch_mcp_server_fragments
            .iter()
            .any(|frag| name_lower == frag || name_lower.contains(frag.as_str()))
            || self
                .stripped_branch_mcp_url_fragments
                .iter()
                .any(|frag| url_lower.contains(frag.as_str()) || url_lower.ends_with(frag.as_str()))
    }

    /// Returns true if an MCP server should be stripped from read-only side branches by exact
    /// first-party server name (never by substring matching like `contains("browser")`).
    pub fn should_strip_readonly_branch_mcp(&self, name_lower: &str) -> bool {
        self.readonly_stripped_mcp_server_names
            .iter()
            .any(|exact| name_lower == exact)
    }

    /// Returns true if an MCP server URL should be rewritten with `/branches/<branchId>`.
    pub fn should_scope_mcp_to_branch(&self, name_lower: &str, url_lower: &str) -> bool {
        self.branch_scoped_mcp_server_names
            .iter()
            .any(|n| name_lower == n)
            || self
                .branch_scoped_mcp_url_fragments
                .iter()
                .any(|frag| url_lower.contains(frag.as_str()))
    }

    /// Formats the XML context directive injected into side-branch sessions (`ADR 0007 §2-§4`).
    pub fn build_branch_context_directive(
        &self,
        session_id: &str,
        branch_id: &str,
        return_policy: BranchReturnPolicy,
        read_only: bool,
    ) -> String {
        self.build_branch_context_directive_with_workspace(
            session_id,
            branch_id,
            return_policy,
            read_only,
            !read_only,
        )
    }

    /// Formats the XML context directive injected into side-branch sessions, distinguishing
    /// read-only branches, isolated Git worktree branches, and shared-workspace bypass branches.
    pub fn build_branch_context_directive_with_workspace(
        &self,
        session_id: &str,
        branch_id: &str,
        return_policy: BranchReturnPolicy,
        read_only: bool,
        isolated_worktree: bool,
    ) -> String {
        let policy_wire = match return_policy {
            BranchReturnPolicy::Direct => "direct",
            BranchReturnPolicy::Manual => "manual",
            BranchReturnPolicy::AgentDecided => "agent_decided",
        };
        let policy_note = match return_policy {
            BranchReturnPolicy::Manual | BranchReturnPolicy::AgentDecided => {
                self.interactive_branch_directive.as_str()
            }
            BranchReturnPolicy::Direct => self.direct_branch_directive.as_str(),
        };
        let mode_note = if read_only {
            self.readonly_workspace_note.as_str()
        } else if isolated_worktree {
            self.worktree_workspace_note.as_str()
        } else {
            self.shared_workspace_bypass_note.as_str()
        };
        let tag = &self.branch_context_tag;
        format!(
            "<{tag} session_id=\"{session_id}\" branch_id=\"{branch_id}\" return_policy=\"{policy_wire}\" read_only=\"{read_only}\">\n{policy_note}\n{mode_note}\n</{tag}>"
        )
    }

    /// Formats the stale-mainline context prefix prepended to side-branch follow-up prompts.
    pub fn format_stale_mainline_prompt(&self, stale_turns: usize, prompt: &str) -> String {
        if stale_turns == 0 {
            return prompt.to_string();
        }
        let prefix = self
            .stale_mainline_prefix_template
            .replace("{turns}", &stale_turns.to_string());
        format!("{prefix}\n\n{prompt}")
    }

    /// Wraps cross-provider handoff context in the configured host XML tag.
    pub fn wrap_handoff_context(&self, raw: &str) -> String {
        let open = self.handoff_open_tag();
        if raw.contains(&open) {
            return raw.to_string();
        }
        let close = self.handoff_close_tag();
        format!("{open}\n{raw}\n{close}")
    }

    /// Returns the opening XML tag for cross-provider handoff summaries.
    pub fn handoff_open_tag(&self) -> String {
        format!("<{}>", self.handoff_context_tag)
    }

    /// Returns the closing XML tag for cross-provider handoff summaries.
    pub fn handoff_close_tag(&self) -> String {
        format!("</{}>", self.handoff_context_tag)
    }

    /// Formats a quoted passage block wrapped in [`Self::quote_tag`].
    pub fn format_quote_block(&self, attrs: &[String], quoted: &str) -> String {
        let tag = &self.quote_tag;
        let open = if attrs.is_empty() {
            format!("<{tag}>")
        } else {
            format!("<{tag} {}>", attrs.join(" "))
        };
        format!("{open}\n{quoted}\n</{tag}>")
    }

    /// Formats the Path B ephemeral summarization prompt wrapping a branch transcript.
    pub fn format_ephemeral_summary_prompt(&self, branch_turns_text: &str) -> String {
        format!(
            "{}\n\n<branch_transcript>\n{branch_turns_text}\n</branch_transcript>",
            self.ephemeral_summary_prompt_intro
        )
    }
}
