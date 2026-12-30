//! Headless UDS/WS daemon entrypoint for `polyglot-acpd`.

mod catalog_bridge;
mod file_stream;
mod server;

use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use acpd_core::engine::{AcpdEngine, EngineConfig};
use acpd_core::hub::{
    AgentAuthStatus, AgentDescriptor, NodeCapabilities, NodeKind, NodeRegister, PlatformKind,
};
use acpd_core::provider::{load_providers_from_dir, ProviderManifest};
use acpd_core::HUB_PROTOCOL_VERSION;
use clap::Parser;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::{info, warn};

/// Standalone headless ACP daemon speaking Polyglot Node/Hub Protocol v1.
#[derive(Debug, Parser)]
#[command(name = "polyglot-acpd", version, about)]
struct DaemonArgs {
    /// Loopback WebSocket bind address for `polyglot-server` (used when `--listen-uds` is not set,
    /// or alongside UDS when `--also-listen-ws` is enabled).
    #[arg(long, default_value = "127.0.0.1:4789")]
    listen_ws: SocketAddr,

    /// Optional Unix domain socket path (`AF_UNIX` on Unix and Windows 10/11; preferred over WS).
    #[arg(long)]
    listen_uds: Option<PathBuf>,

    /// Also serve the loopback WebSocket listener when `--listen-uds` is set.
    #[arg(long, default_value_t = false)]
    also_listen_ws: bool,

    /// Outbound worker mode: dial a remote `polyglot-server` Hub WebSocket URL (`/v1/ws`) instead
    /// of listening locally. Falls back to `POLYGLOT_HUB_WS_URL` when omitted.
    #[arg(long)]
    connect_ws: Option<String>,

    /// Path to a mode-0600 file containing the Bearer token for `--connect-ws` (keeps secrets off
    /// process argv). Takes precedence over `--token` and `--worker-token-env`.
    #[arg(long)]
    token_file: Option<PathBuf>,

    /// Optional direct Bearer token for `--connect-ws` (prefer `--token-file` or env in production).
    #[arg(long)]
    token: Option<String>,

    /// Environment variable name holding the Bearer token for `--connect-ws`.
    #[arg(long, default_value = "POLYGLOT_WORKER_TOKEN")]
    worker_token_env: String,

    /// Maximum reconnect backoff in seconds for `--connect-ws` mode.
    #[arg(long, default_value_t = 30)]
    reconnect_max_secs: u64,

    /// Directory containing declarative provider manifests (`*.yaml`).
    #[arg(long, default_value = "spec/providers")]
    providers_dir: PathBuf,

    /// Legacy optional data directory flag (accepted for CLI compatibility; acpd is stateless-disk).
    #[arg(long)]
    data_dir: Option<PathBuf>,

    /// Stable node identifier announced in `node.register`.
    #[arg(long, default_value = "acpd-local")]
    node_id: String,

    /// Human-readable display name for this daemon node.
    #[arg(long, default_value = "Polyglot ACP Daemon")]
    node_name: String,

    /// Heartbeat interval in seconds emitted to connected Hub peers.
    #[arg(long, default_value_t = 15)]
    heartbeat_secs: u64,

    /// Shut down immediately when stdin reaches EOF (used when supervised as a managed sidecar
    /// by `polyglot-server`, preventing orphan daemons if the parent crashes abruptly).
    #[arg(long, default_value_t = false)]
    exit_on_stdin_eof: bool,

    /// Validate manifests, print the `node.register` JSON, and exit.
    #[arg(long, default_value_t = false)]
    check: bool,
}

fn current_platform() -> PlatformKind {
    if cfg!(target_os = "windows") {
        PlatformKind::Windows
    } else if cfg!(target_os = "macos") {
        PlatformKind::Macos
    } else if cfg!(target_os = "android") {
        PlatformKind::Android
    } else if cfg!(target_os = "ios") {
        PlatformKind::Ios
    } else {
        PlatformKind::Linux
    }
}

fn build_node_register(args: &DaemonArgs, manifests: &[ProviderManifest]) -> NodeRegister {
    let agents = manifests
        .iter()
        .map(|manifest| AgentDescriptor {
            id: manifest.id.clone(),
            name: manifest.name.clone(),
            provider_kind: manifest.provider_kind,
            is_built_in: manifest.is_built_in,
            installed: false,
            version: None,
            auth_status: AgentAuthStatus::Unknown,
            tier_label: None,
            supports_subscription_quota: manifest.capabilities.supports_subscription_quota,
            supports_native_steer: false,
            native_auto_compact_env_var: manifest
                .extensions
                .compaction
                .auto_compact_env_var
                .clone()
                .filter(|s| !s.trim().is_empty()),
            native_auto_compact_supports_percent: manifest
                .extensions
                .compaction
                .env_supports_percent,
            config_options: Vec::new(),
            available_commands: Vec::new(),
            model_config_options: std::collections::BTreeMap::new(),
        })
        .collect();

    NodeRegister {
        node_id: args.node_id.clone(),
        name: args.node_name.clone(),
        kind: NodeKind::AcpdDaemon,
        platform: current_platform(),
        arch: Some(std::env::consts::ARCH.to_string()),
        hostname: None,
        app_version: env!("CARGO_PKG_VERSION").to_string(),
        protocol_version: HUB_PROTOCOL_VERSION,
        capabilities: NodeCapabilities {
            supports_local_shell: false,
            supports_fts_search: false,
            ..NodeCapabilities::default()
        },
        agents,
        active_workspace_path: None,
        active_session_id: None,
        projects: Vec::new(),
        sessions: Vec::new(),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = DaemonArgs::parse();
    let manifests = if args.providers_dir.exists() {
        load_providers_from_dir(&args.providers_dir)?
    } else if args.check {
        return Err(format!(
            "Providers directory does not exist: {}",
            args.providers_dir.display()
        )
        .into());
    } else {
        warn!(
            dir = %args.providers_dir.display(),
            "Providers directory does not exist; starting with empty manifest list"
        );
        Vec::new()
    };

    if args.check {
        if manifests.is_empty() {
            return Err(format!(
                "No provider manifests (*.yaml) found in {}",
                args.providers_dir.display()
            )
            .into());
        }
        let registration = build_node_register(&args, &manifests);
        println!("{}", serde_json::to_string_pretty(&registration)?);
        return Ok(());
    }

    let _ = &args.data_dir;
    let engine = AcpdEngine::new(EngineConfig {
        node_id: args.node_id.clone(),
        node_name: args.node_name.clone(),
        node_kind: NodeKind::AcpdDaemon,
        providers_dir: None,
        manifests,
        ..Default::default()
    })
    .await?;

    let provider_count = engine.manifests_snapshot().await.len();
    info!(
        node_id = %engine.node_id(),
        providers = provider_count,
        protocol_version = HUB_PROTOCOL_VERSION,
        "Initialized stateless polyglot-acpd engine"
    );

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let signal_tx = shutdown_tx.clone();
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        info!("Received Ctrl+C; initiating polyglot-acpd shutdown");
        let _ = signal_tx.send(true);
    });

    if args.exit_on_stdin_eof {
        let eof_tx = shutdown_tx.clone();
        let _ = std::thread::Builder::new()
            .name("acpd-stdin-watchdog".to_string())
            .spawn(move || {
                use std::io::Read;
                let mut stdin = std::io::stdin().lock();
                let mut buf = [0u8; 64];
                loop {
                    match stdin.read(&mut buf) {
                        Ok(0) | Err(_) => {
                            info!("Parent stdin closed (EOF); shutting down managed polyglot-acpd");
                            let _ = eof_tx.send(true);
                            break;
                        }
                        Ok(_) => {}
                    }
                }
            });
    }

    let heartbeat = Duration::from_secs(args.heartbeat_secs.max(1));

    let connect_ws_url = args
        .connect_ws
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            std::env::var("POLYGLOT_HUB_WS_URL")
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
        });

    if let Some(hub_ws_url) = connect_ws_url {
        let bearer_token = resolve_worker_token(&args)?;
        server::connect_outbound_ws(
            hub_ws_url,
            bearer_token,
            engine.clone(),
            heartbeat,
            Duration::from_secs(args.reconnect_max_secs.max(1)),
            shutdown_rx,
        )
        .await?;
    } else {
        match (&args.listen_uds, args.also_listen_ws) {
            (Some(uds_path), false) => {
                server::serve_uds(uds_path.clone(), engine.clone(), heartbeat, shutdown_rx).await?;
            }
            (Some(uds_path), true) => {
                let listener = TcpListener::bind(args.listen_ws).await?;
                let ws_task =
                    server::serve_ws(listener, engine.clone(), heartbeat, shutdown_rx.clone());
                let uds_task =
                    server::serve_uds(uds_path.clone(), engine.clone(), heartbeat, shutdown_rx);
                tokio::try_join!(uds_task, ws_task)?;
            }
            (None, _) => {
                let listener = TcpListener::bind(args.listen_ws).await?;
                server::serve_ws(listener, engine.clone(), heartbeat, shutdown_rx).await?;
            }
        }
    }

    engine.shutdown().await;
    Ok(())
}

fn resolve_worker_token(args: &DaemonArgs) -> std::io::Result<Option<String>> {
    if let Some(ref path) = args.token_file {
        let raw = std::fs::read_to_string(path)?;
        let trimmed = raw.trim();
        if !trimmed.is_empty() {
            return Ok(Some(trimmed.to_string()));
        }
    }
    if let Some(ref direct) = args.token {
        let trimmed = direct.trim();
        if !trimmed.is_empty() {
            return Ok(Some(trimmed.to_string()));
        }
    }
    if !args.worker_token_env.trim().is_empty() {
        if let Ok(val) = std::env::var(args.worker_token_env.trim()) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Ok(Some(trimmed.to_string()));
            }
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;

    #[test]
    fn builds_registration_from_spec_providers() {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .join("..")
            .join("spec")
            .join("providers");
        let manifests = load_providers_from_dir(&dir).expect("loads providers");
        let args = DaemonArgs::parse_from([
            "polyglot-acpd",
            "--providers-dir",
            dir.to_str().expect("utf8 path"),
            "--node-id",
            "node-test",
            "--check",
        ]);
        let reg = build_node_register(&args, &manifests);
        assert_eq!(reg.node_id, "node-test");
        assert_eq!(reg.protocol_version, 1);
        assert_eq!(reg.kind, NodeKind::AcpdDaemon);
        assert_eq!(reg.agents.len(), 3);
    }
}
