//! Headless WS/UDS daemon entrypoint skeleton for `polyglot-acpd`.

use std::net::SocketAddr;
use std::path::PathBuf;

use acpd_core::hub::{
    AgentAuthStatus, AgentDescriptor, NodeCapabilities, NodeKind, NodeRegister, PlatformKind,
};
use acpd_core::provider::{load_providers_from_dir, ProviderManifest};
use acpd_core::HUB_PROTOCOL_VERSION;
use clap::Parser;
use tokio::net::TcpListener;
use tracing::{info, warn};

/// Standalone headless ACP daemon speaking Polyglot Node/Hub Protocol v1.
#[derive(Debug, Parser)]
#[command(name = "polyglot-acpd", version, about)]
struct DaemonArgs {
    /// Loopback WebSocket bind address for `polyglot-server` (Go Hub).
    #[arg(long, default_value = "127.0.0.1:4789")]
    listen_ws: SocketAddr,

    /// Optional Unix domain socket path (Unix hosts only; preferred over TCP when set).
    #[arg(long)]
    listen_uds: Option<PathBuf>,

    /// Directory containing declarative provider manifests (`*.yaml`).
    #[arg(long, default_value = "spec/providers")]
    providers_dir: PathBuf,

    /// Stable node identifier announced in `node.register`.
    #[arg(long, default_value = "acpd-local")]
    node_id: String,

    /// Human-readable display name for this daemon node.
    #[arg(long, default_value = "Polyglot ACP Daemon")]
    node_name: String,

    /// Validate manifests, print the `node.register` skeleton JSON, and exit.
    #[arg(long, default_value_t = false)]
    check: bool,
}

fn current_platform() -> PlatformKind {
    if cfg!(target_os = "windows") {
        PlatformKind::Windows
    } else if cfg!(target_os = "macos") {
        PlatformKind::Macos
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
            config_options: Vec::new(),
            available_commands: Vec::new(),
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
        capabilities: NodeCapabilities::default(),
        agents,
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
    let manifests = load_providers_from_dir(&args.providers_dir)?;
    let registration = build_node_register(&args, &manifests);

    info!(
        node_id = %registration.node_id,
        providers = manifests.len(),
        protocol_version = registration.protocol_version,
        "Loaded provider manifests for polyglot-acpd"
    );

    if args.check {
        println!("{}", serde_json::to_string_pretty(&registration)?);
        return Ok(());
    }

    #[cfg(unix)]
    if let Some(uds_path) = &args.listen_uds {
        if uds_path.exists() {
            std::fs::remove_file(uds_path)?;
        }
        let listener = tokio::net::UnixListener::bind(uds_path)?;
        info!(path = %uds_path.display(), "Listening on Unix domain socket (Phase 0 skeleton)");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {
                info!("Shutting down polyglot-acpd UDS listener");
            }
            accept_res = listener.accept() => {
                match accept_res {
                    Ok((_stream, _addr)) => {
                        info!("Accepted UDS peer connection (Phase 1 transport pending)");
                    }
                    Err(err) => warn!(error = %err, "UDS accept failed"),
                }
            }
        }
        return Ok(());
    }

    #[cfg(not(unix))]
    if let Some(uds_path) = &args.listen_uds {
        warn!(
            path = %uds_path.display(),
            "Unix domain sockets are not enabled on this platform; falling back to loopback WS"
        );
    }

    let listener = TcpListener::bind(args.listen_ws).await?;
    info!(
        addr = %listener.local_addr()?,
        "Listening on loopback TCP/WS address (Phase 0 skeleton)"
    );
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Shutting down polyglot-acpd TCP listener");
        }
        accept_res = listener.accept() => {
            match accept_res {
                Ok((_stream, peer)) => {
                    info!(peer = %peer, "Accepted TCP peer (Phase 1 WS upgrade pending)");
                }
                Err(err) => warn!(error = %err, "TCP accept failed"),
            }
        }
    }

    Ok(())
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
