//! Streaming HTTP/1.1 & HTTPS uploader for `node.file.stream.pull` (`ADR 0007 §4.6`).
//!
//! Serves both `source.kind == "path"` (workspace-root-bounded local files) and
//! `source.kind == "entry_asset"` (decoded transcript image assets) using constant `64 KiB`
//! chunk buffers with zero whole-file allocation and zero extra HTTP client dependencies.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use acpd_core::catalog_pager::resolve_entry_asset;
use acpd_core::engine::AcpdEngine;
use acpd_core::hub::{
    CatalogErrorCode, Envelope, NodeFileStreamPullRequest, NodeFileStreamSource,
    MAX_FILE_STREAM_BYTES,
};
use acpd_core::now_rfc3339;
use acpd_core::transfer::{base64_decode_streaming, sha256_file_hex};
use rustls::pki_types::ServerName;
use rustls::{ClientConfig, RootCertStore};
use serde_json::json;
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio_rustls::TlsConnector;
use tracing::{debug, warn};
use uuid::Uuid;

/// Fixed streaming chunk size (`64 KiB`) used for both disk reads and base64 decoding.
pub const STREAM_CHUNK_BYTES: usize = 64 * 1024;

/// Maximum time allowed to connect and finish an HTTP PUT upload to the Hub.
const UPLOAD_CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
const UPLOAD_IO_TIMEOUT: Duration = Duration::from_secs(60);

/// Hub HTTP upload destination derived from `--connect-ws` or `POLYGLOT_HUB_HTTP_URL`.
#[derive(Debug, Clone)]
pub struct HubHttpUploadTarget {
    /// Base HTTP(S) origin without trailing slash (e.g. `"https://hub.example.com"`).
    pub base_url: String,
    /// Optional Bearer token for authenticating the `PUT /v1/nodes/{nodeId}/file-streams/{streamId}` call.
    pub bearer_token: Option<String>,
    /// Effective announced `nodeId` used in the upload URL path.
    pub node_id: String,
}

/// Derives an HTTP(S) origin (`http://host[:port]` or `https://host[:port]`) from a Hub WS/HTTP URL.
pub fn derive_hub_http_base_url(hub_ws_url: &str) -> Option<String> {
    let origin = parse_http_origin(hub_ws_url).ok()?;
    let scheme = if origin.is_https { "https" } else { "http" };
    Some(format!("{scheme}://{}", origin.host_header))
}

/// Resolves the [`HubHttpUploadTarget`] from an explicit derived URL or `POLYGLOT_HUB_HTTP_URL`.
pub fn resolve_hub_http_upload_target(
    derived_base_url: Option<String>,
    bearer_token: Option<String>,
    effective_node_id: String,
) -> Option<HubHttpUploadTarget> {
    let base_url = derived_base_url
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("POLYGLOT_HUB_HTTP_URL")
                .ok()
                .and_then(|v| derive_hub_http_base_url(&v))
        })?;
    let token = bearer_token.or_else(|| {
        std::env::var("POLYGLOT_WORKER_TOKEN")
            .ok()
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
    });
    Some(HubHttpUploadTarget {
        base_url: base_url.trim_end_matches('/').to_string(),
        bearer_token: token,
        node_id: effective_node_id,
    })
}

/// Executes one `node.file.stream.pull` request, uploading raw binary bytes to the Hub over
/// `PUT /v1/nodes/{nodeId}/file-streams/{streamId}` or signaling `node.file.stream.error`
/// (including `304 not_modified`) over the WebSocket control channel.
pub async fn handle_file_stream_pull(
    engine: AcpdEngine,
    upload_target: Option<HubHttpUploadTarget>,
    req: NodeFileStreamPullRequest,
    control_tx: mpsc::Sender<String>,
) {
    let stream_id = req.stream_id.trim().to_string();
    if stream_id.is_empty() || !is_safe_url_segment(&stream_id) {
        warn!(stream_id = %req.stream_id, "Ignoring node.file.stream.pull with invalid streamId");
        return;
    }

    let Some(target) = upload_target else {
        send_stream_error(
            &control_tx,
            engine.node_id(),
            &stream_id,
            CatalogErrorCode::InternalError.as_str(),
            502,
            "Hub HTTP upload base URL is not configured on this daemon",
            None,
        )
        .await;
        return;
    };

    if !is_safe_url_segment(&target.node_id) {
        send_stream_error(
            &control_tx,
            engine.node_id(),
            &stream_id,
            CatalogErrorCode::InvalidPayload.as_str(),
            400,
            "invalid nodeId for HTTP file stream upload",
            None,
        )
        .await;
        return;
    }

    match req.source {
        NodeFileStreamSource::EntryAsset {
            session_id,
            entry_id,
            trace_entry_id,
            asset_id,
        } => {
            handle_entry_asset_pull(
                &engine,
                &target,
                &stream_id,
                &session_id,
                &entry_id,
                trace_entry_id.as_deref(),
                &asset_id,
                req.if_none_match.as_deref(),
                &control_tx,
            )
            .await;
        }
        NodeFileStreamSource::Path {
            path,
            workspace_path,
        } => {
            handle_path_pull(
                &engine,
                &target,
                &stream_id,
                &path,
                workspace_path.as_deref(),
                req.if_none_match.as_deref(),
                &control_tx,
            )
            .await;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_entry_asset_pull(
    engine: &AcpdEngine,
    target: &HubHttpUploadTarget,
    stream_id: &str,
    session_id: &str,
    entry_id: &str,
    trace_entry_id: Option<&str>,
    asset_id: &str,
    if_none_match: Option<&str>,
    control_tx: &mpsc::Sender<String>,
) {
    let Some((entry, _)) = engine
        .session_entry_by_id(session_id, entry_id, trace_entry_id)
        .await
    else {
        let session_exists = engine.session_entries_snapshot(session_id).await.is_some();
        let (code, status, msg) = if session_exists {
            (
                CatalogErrorCode::AssetNotFound.as_str(),
                404,
                format!("entry {entry_id:?} not found in session {session_id:?}"),
            )
        } else {
            (
                CatalogErrorCode::SessionNotFound.as_str(),
                404,
                format!("session {session_id:?} not found"),
            )
        };
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            code,
            status,
            &msg,
            None,
        )
        .await;
        return;
    };

    let resolved = match resolve_entry_asset(&entry, asset_id) {
        Ok(r) => r,
        Err(CatalogErrorCode::AssetNotFound) => {
            send_stream_error(
                control_tx,
                &target.node_id,
                stream_id,
                CatalogErrorCode::AssetNotFound.as_str(),
                404,
                &format!("asset {asset_id:?} not found on entry {entry_id:?}"),
                None,
            )
            .await;
            return;
        }
        Err(code) => {
            send_stream_error(
                control_tx,
                &target.node_id,
                stream_id,
                code.as_str(),
                400,
                "invalid image asset encoding",
                None,
            )
            .await;
            return;
        }
    };

    if resolved.byte_size > MAX_FILE_STREAM_BYTES {
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            CatalogErrorCode::AssetTooLarge.as_str(),
            413,
            &format!(
                "asset size {} exceeds maximum allowed stream limit ({} bytes)",
                resolved.byte_size, MAX_FILE_STREAM_BYTES
            ),
            None,
        )
        .await;
        return;
    }

    let etag = format!("\"{}\"", resolved.sha256);
    if etag_matches(if_none_match, &resolved.sha256) {
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            "not_modified",
            304,
            "Not Modified",
            Some(&etag),
        )
        .await;
        return;
    }

    let upload_res = upload_entry_asset_streaming(
        target,
        stream_id,
        &resolved.mime_type,
        resolved.byte_size,
        &etag,
        &resolved.base64_data,
    )
    .await;

    if let Err(err) = upload_res {
        warn!(
            stream_id,
            session_id,
            entry_id,
            asset_id,
            error = %err,
            "Failed streaming entry_asset upload to Hub"
        );
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            CatalogErrorCode::InternalError.as_str(),
            502,
            &err,
            None,
        )
        .await;
    }
}

// Legacy complexity (32/25); split during follow-up refactor.
#[allow(clippy::too_many_arguments, clippy::cognitive_complexity)]
async fn handle_path_pull(
    engine: &AcpdEngine,
    target: &HubHttpUploadTarget,
    stream_id: &str,
    raw_path: &str,
    workspace_path: Option<&str>,
    if_none_match: Option<&str>,
    control_tx: &mpsc::Sender<String>,
) {
    let trimmed = raw_path.trim();
    if trimmed.is_empty() {
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            CatalogErrorCode::InvalidPayload.as_str(),
            400,
            "path must not be empty",
            None,
        )
        .await;
        return;
    }

    let candidate = {
        let p = PathBuf::from(trimmed);
        if p.is_absolute() {
            p
        } else if let Some(ws) = workspace_path.map(str::trim).filter(|s| !s.is_empty()) {
            PathBuf::from(ws).join(p)
        } else {
            p
        }
    };

    let allowed_roots = engine.allowed_workspace_roots().await;
    let mut canonical_roots = Vec::with_capacity(allowed_roots.len());
    for root in &allowed_roots {
        if let Ok(canon_root) = tokio::fs::canonicalize(root).await {
            canonical_roots.push(canon_root);
        }
    }
    if canonical_roots.is_empty() {
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            CatalogErrorCode::Forbidden.as_str(),
            403,
            "requested file path is outside allowed workspace roots",
            None,
        )
        .await;
        return;
    }

    let canonical_path = match tokio::fs::canonicalize(&candidate).await {
        Ok(c) => c,
        Err(_) => {
            send_stream_error(
                control_tx,
                &target.node_id,
                stream_id,
                CatalogErrorCode::AssetNotFound.as_str(),
                404,
                "requested file does not exist",
                None,
            )
            .await;
            return;
        }
    };

    // Enforce workspace root boundary strictly against registered projects/sessions.
    let mut allowed = canonical_roots
        .iter()
        .any(|canon_root| canonical_path.starts_with(canon_root));
    if allowed {
        if let Some(ws) = workspace_path.map(str::trim).filter(|s| !s.is_empty()) {
            match tokio::fs::canonicalize(ws).await {
                Ok(canon_ws) if canonical_path.starts_with(&canon_ws) => {}
                _ => allowed = false,
            }
        }
    }
    if !allowed {
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            CatalogErrorCode::Forbidden.as_str(),
            403,
            "requested file path is outside allowed workspace roots",
            None,
        )
        .await;
        return;
    }

    let meta = match tokio::fs::metadata(&canonical_path).await {
        Ok(m) if m.is_file() => m,
        _ => {
            send_stream_error(
                control_tx,
                &target.node_id,
                stream_id,
                CatalogErrorCode::AssetNotFound.as_str(),
                404,
                "requested path is not a regular file",
                None,
            )
            .await;
            return;
        }
    };

    let byte_size = meta.len();
    if byte_size > MAX_FILE_STREAM_BYTES {
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            CatalogErrorCode::AssetTooLarge.as_str(),
            413,
            &format!(
                "file size {} exceeds maximum allowed stream limit ({} bytes)",
                byte_size, MAX_FILE_STREAM_BYTES
            ),
            None,
        )
        .await;
        return;
    }

    let hash_path = canonical_path.clone();
    let sha256 = match tokio::task::spawn_blocking(move || sha256_file_hex(&hash_path)).await {
        Ok(Ok(hex)) => hex,
        _ => {
            send_stream_error(
                control_tx,
                &target.node_id,
                stream_id,
                CatalogErrorCode::InternalError.as_str(),
                502,
                "failed hashing requested file",
                None,
            )
            .await;
            return;
        }
    };

    let etag = format!("\"{sha256}\"");
    if etag_matches(if_none_match, &sha256) {
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            "not_modified",
            304,
            "Not Modified",
            Some(&etag),
        )
        .await;
        return;
    }

    let content_type = guess_mime_from_path(&canonical_path);
    if let Err(err) = upload_file_streaming(
        target,
        stream_id,
        content_type,
        byte_size,
        &etag,
        &canonical_path,
    )
    .await
    {
        warn!(stream_id, error = %err, "Failed streaming path file upload to Hub");
        send_stream_error(
            control_tx,
            &target.node_id,
            stream_id,
            CatalogErrorCode::InternalError.as_str(),
            502,
            &err,
            None,
        )
        .await;
    }
}

async fn send_stream_error(
    control_tx: &mpsc::Sender<String>,
    node_id: &str,
    stream_id: &str,
    code: &str,
    status_code: u16,
    message: &str,
    etag: Option<&str>,
) {
    let mut payload = json!({
        "nodeId": node_id,
        "streamId": stream_id,
        "code": code,
        "message": message,
        "statusCode": status_code,
    });
    if let Some(tag) = etag {
        payload["etag"] = json!(tag);
    }
    let mut env = Envelope::new(
        format!("fserr-{}", Uuid::new_v4().simple()),
        "node.file.stream.error",
        now_rfc3339(),
        payload,
    );
    env.node_id = Some(node_id.to_string());
    if let Ok(encoded) = serde_json::to_string(&env) {
        let _ = control_tx.send(encoded).await;
    }
}

fn etag_matches(if_none_match: Option<&str>, sha256_hex: &str) -> bool {
    let Some(raw) = if_none_match else {
        return false;
    };
    let trimmed = raw.trim();
    if trimmed == "*" {
        return true;
    }
    for candidate in trimmed.split(',') {
        let norm = candidate
            .trim()
            .trim_start_matches("W/")
            .trim_matches('"')
            .trim();
        if norm.eq_ignore_ascii_case(sha256_hex) {
            return true;
        }
    }
    false
}

fn is_safe_url_segment(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= 256
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b':'))
}

fn guess_mime_from_path(path: &Path) -> &'static str {
    let ext = path
        .extension()
        .and_then(|e| e.to_str())
        .map(|s| s.to_ascii_lowercase());
    match ext.as_deref() {
        Some("png") => "image/png",
        Some("jpg" | "jpeg") => "image/jpeg",
        Some("gif") => "image/gif",
        Some("webp") => "image/webp",
        Some("svg") => "image/svg+xml",
        Some("bmp") => "image/bmp",
        Some("pdf") => "application/pdf",
        Some("json") => "application/json",
        Some("txt" | "md" | "log") => "text/plain; charset=utf-8",
        Some("html" | "htm") => "text/html; charset=utf-8",
        Some("mp3") => "audio/mpeg",
        Some("wav") => "audio/wav",
        Some("mp4") => "video/mp4",
        Some("webm") => "video/webm",
        _ => "application/octet-stream",
    }
}

fn is_safe_http_header_value(s: &str) -> bool {
    !s.is_empty()
        && !s
            .bytes()
            .any(|b| b < 0x20 || b == 0x7f || b == b'\r' || b == b'\n')
}

fn sanitize_content_type(raw: &str) -> String {
    let trimmed = raw.trim();
    if !trimmed.is_empty()
        && trimmed.len() <= 128
        && is_safe_http_header_value(trimmed)
        && trimmed.contains('/')
    {
        trimmed.to_string()
    } else {
        "application/octet-stream".to_string()
    }
}

struct ParsedHttpOrigin {
    is_https: bool,
    host: String,
    port: u16,
    host_header: String,
}

fn parse_http_origin(base_url: &str) -> Result<ParsedHttpOrigin, String> {
    let trimmed = base_url.trim();
    let (is_https, rest) = if let Some(r) = trimmed.strip_prefix("https://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("wss://") {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix("http://") {
        (false, r)
    } else if let Some(r) = trimmed.strip_prefix("ws://") {
        (false, r)
    } else {
        return Err(format!("unsupported Hub HTTP URL scheme: {base_url}"));
    };
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("").trim();
    if authority.is_empty() || !is_safe_http_header_value(authority) {
        return Err(format!(
            "missing or invalid host in Hub HTTP URL: {base_url}"
        ));
    }
    let default_port = if is_https { 443 } else { 80 };
    let (host, port) = if let Some(stripped) = authority.strip_prefix('[') {
        let Some(end_bracket) = stripped.find(']') else {
            return Err(format!("invalid IPv6 authority: {authority}"));
        };
        let ip = &stripped[..end_bracket];
        let after = &stripped[end_bracket + 1..];
        let port = if let Some(port_str) = after.strip_prefix(':') {
            port_str
                .parse::<u16>()
                .map_err(|_| format!("invalid port in authority: {authority}"))?
        } else {
            default_port
        };
        (ip.to_string(), port)
    } else if let Some((h, p_str)) = authority.rsplit_once(':') {
        let port = p_str
            .parse::<u16>()
            .map_err(|_| format!("invalid port in authority: {authority}"))?;
        (h.to_string(), port)
    } else {
        (authority.to_string(), default_port)
    };

    Ok(ParsedHttpOrigin {
        is_https,
        host,
        port,
        host_header: authority.to_string(),
    })
}

enum HttpTransport {
    Plain(TcpStream),
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
}

impl HttpTransport {
    async fn connect(origin: &ParsedHttpOrigin) -> Result<Self, String> {
        let tcp = tokio::time::timeout(
            UPLOAD_CONNECT_TIMEOUT,
            TcpStream::connect((origin.host.as_str(), origin.port)),
        )
        .await
        .map_err(|_| "timed out connecting to Hub HTTP endpoint".to_string())?
        .map_err(|e| format!("failed connecting to Hub HTTP endpoint: {e}"))?;

        if !origin.is_https {
            return Ok(Self::Plain(tcp));
        }

        let mut root_store = RootCertStore::empty();
        root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        // Workspace pins `rustls` with the `ring` feature (no `aws-lc-rs` dependency).
        #[allow(deprecated)]
        let crypto_provider = Arc::new(rustls::crypto::ring::default_provider());
        let config = ClientConfig::builder_with_provider(crypto_provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| format!("failed initializing TLS config: {e}"))?
            .with_root_certificates(root_store)
            .with_no_client_auth();
        let connector = TlsConnector::from(Arc::new(config));
        let server_name = ServerName::try_from(origin.host.clone())
            .map_err(|_| format!("invalid TLS server name: {}", origin.host))?;
        let tls = tokio::time::timeout(UPLOAD_CONNECT_TIMEOUT, connector.connect(server_name, tcp))
            .await
            .map_err(|_| "TLS handshake timed out".to_string())?
            .map_err(|e| format!("TLS handshake failed: {e}"))?;
        Ok(Self::Tls(Box::new(tls)))
    }

    async fn write_all_timed(&mut self, buf: &[u8]) -> Result<(), String> {
        tokio::time::timeout(UPLOAD_IO_TIMEOUT, async {
            match self {
                Self::Plain(s) => s.write_all(buf).await,
                Self::Tls(s) => s.write_all(buf).await,
            }
        })
        .await
        .map_err(|_| "timed out writing file stream bytes to Hub".to_string())?
        .map_err(|e| format!("failed writing file stream bytes to Hub: {e}"))
    }

    async fn flush_timed(&mut self) -> Result<(), String> {
        tokio::time::timeout(UPLOAD_IO_TIMEOUT, async {
            match self {
                Self::Plain(s) => s.flush().await,
                Self::Tls(s) => s.flush().await,
            }
        })
        .await
        .map_err(|_| "timed out flushing file stream to Hub".to_string())?
        .map_err(|e| format!("failed flushing file stream to Hub: {e}"))
    }

    async fn read_status_line(&mut self) -> Result<u16, String> {
        match self {
            Self::Plain(s) => read_http_response_status(s).await,
            Self::Tls(s) => read_http_response_status(s).await,
        }
    }
}

async fn read_http_response_status<R: AsyncRead + Unpin>(reader: &mut R) -> Result<u16, String> {
    let mut buf = [0u8; 1024];
    let n = tokio::time::timeout(UPLOAD_IO_TIMEOUT, reader.read(&mut buf))
        .await
        .map_err(|_| "timed out reading Hub file stream upload response".to_string())?
        .map_err(|e| format!("failed reading Hub file stream upload response: {e}"))?;
    if n == 0 {
        return Err("Hub closed connection without HTTP status line".to_string());
    }
    let text = String::from_utf8_lossy(&buf[..n]);
    let first_line = text.lines().next().unwrap_or("");
    let code_str = first_line.split_whitespace().nth(1).unwrap_or("");
    let status = code_str
        .parse::<u16>()
        .map_err(|_| format!("invalid HTTP status line from Hub: {first_line}"))?;
    Ok(status)
}

fn build_put_request_headers(
    origin: &ParsedHttpOrigin,
    target: &HubHttpUploadTarget,
    stream_id: &str,
    content_type: &str,
    content_length: u64,
    etag: &str,
) -> Result<String, String> {
    if !is_safe_url_segment(&target.node_id) {
        return Err("invalid nodeId in upload target".to_string());
    }
    if !is_safe_url_segment(stream_id) {
        return Err("invalid streamId in upload target".to_string());
    }
    if !is_safe_http_header_value(&origin.host_header) {
        return Err("invalid Host header in Hub origin".to_string());
    }
    if !is_safe_http_header_value(etag) {
        return Err("invalid ETag header value".to_string());
    }
    let safe_ct = sanitize_content_type(content_type);
    let mut hdr = format!(
        "PUT /v1/nodes/{}/file-streams/{} HTTP/1.1\r\nHost: {}\r\nContent-Type: {}\r\nContent-Length: {}\r\nETag: {}\r\nConnection: close\r\n",
        target.node_id, stream_id, origin.host_header, safe_ct, content_length, etag
    );
    if let Some(ref token) = target.bearer_token {
        let trimmed = token.trim();
        if !trimmed.is_empty() {
            if !is_safe_http_header_value(trimmed) {
                return Err("invalid bearer token header value".to_string());
            }
            hdr.push_str(&format!("Authorization: Bearer {trimmed}\r\n"));
        }
    }
    hdr.push_str("\r\n");
    Ok(hdr)
}

async fn upload_file_streaming(
    target: &HubHttpUploadTarget,
    stream_id: &str,
    content_type: &str,
    byte_size: u64,
    etag: &str,
    file_path: &Path,
) -> Result<(), String> {
    let origin = parse_http_origin(&target.base_url)?;
    let header =
        build_put_request_headers(&origin, target, stream_id, content_type, byte_size, etag)?;
    let mut transport = HttpTransport::connect(&origin).await?;
    transport.write_all_timed(header.as_bytes()).await?;

    let mut file = File::open(file_path)
        .await
        .map_err(|e| format!("failed opening file for streaming: {e}"))?;
    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
    let mut sent: u64 = 0;
    loop {
        let n = file
            .read(&mut buf)
            .await
            .map_err(|e| format!("failed reading file chunk: {e}"))?;
        if n == 0 {
            break;
        }
        sent = sent.saturating_add(n as u64);
        if sent > byte_size {
            return Err("file grew beyond announced Content-Length during stream".to_string());
        }
        transport.write_all_timed(&buf[..n]).await?;
    }
    transport.flush_timed().await?;

    let status = transport.read_status_line().await?;
    if (200..300).contains(&status) {
        debug!(
            stream_id,
            bytes = sent,
            "Completed streaming file upload to Hub"
        );
        Ok(())
    } else {
        Err(format!(
            "Hub rejected file stream upload with HTTP {status}"
        ))
    }
}

async fn upload_entry_asset_streaming(
    target: &HubHttpUploadTarget,
    stream_id: &str,
    content_type: &str,
    byte_size: u64,
    etag: &str,
    base64_data: &str,
) -> Result<(), String> {
    let origin = parse_http_origin(&target.base_url)?;
    let header =
        build_put_request_headers(&origin, target, stream_id, content_type, byte_size, etag)?;
    let mut transport = HttpTransport::connect(&origin).await?;
    transport.write_all_timed(header.as_bytes()).await?;

    // Stream decoded 64 KiB chunks over a bounded channel (depth 2) so peak memory stays O(128 KiB)
    // even for 5-64 MiB images without holding any blocking decode loop on the async executor.
    let (chunk_tx, mut chunk_rx) = mpsc::channel::<Vec<u8>>(2);
    let b64_owned = base64_data.to_string();
    let decode_handle = tokio::task::spawn_blocking(move || -> Result<u64, String> {
        base64_decode_streaming(&b64_owned, STREAM_CHUNK_BYTES, |chunk| {
            chunk_tx
                .blocking_send(chunk.to_vec())
                .map_err(|_| "upload channel closed")
        })
        .map_err(|e| e.to_string())
    });

    let mut sent: u64 = 0;
    while let Some(chunk) = chunk_rx.recv().await {
        sent = sent.saturating_add(chunk.len() as u64);
        transport.write_all_timed(&chunk).await?;
    }
    let decoded = decode_handle
        .await
        .map_err(|e| format!("base64 decode task panicked: {e}"))??;
    if decoded != byte_size || sent != byte_size {
        return Err(format!(
            "decoded asset byte count mismatch: expected {byte_size}, decoded {decoded}, sent {sent}"
        ));
    }

    transport.flush_timed().await?;
    let status = transport.read_status_line().await?;
    if (200..300).contains(&status) {
        debug!(
            stream_id,
            bytes = sent,
            "Completed streaming entry_asset upload to Hub"
        );
        Ok(())
    } else {
        Err(format!(
            "Hub rejected entry_asset upload with HTTP {status}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_http_origins_from_ws_urls() {
        assert_eq!(
            derive_hub_http_base_url("wss://hub.example.com/v1/ws?foo=bar").as_deref(),
            Some("https://hub.example.com")
        );
        assert_eq!(
            derive_hub_http_base_url("ws://127.0.0.1:8080/v1/ws").as_deref(),
            Some("http://127.0.0.1:8080")
        );
        assert_eq!(
            derive_hub_http_base_url("ws://[::1]:9000/ws").as_deref(),
            Some("http://[::1]:9000")
        );
        assert_eq!(derive_hub_http_base_url("ftp://example.com"), None);
    }

    #[test]
    fn matches_strong_and_weak_etags() {
        let sha = "abcdef0123456789";
        assert!(etag_matches(Some("\"abcdef0123456789\""), sha));
        assert!(etag_matches(Some("W/\"abcdef0123456789\""), sha));
        assert!(etag_matches(Some("\"other\", \"ABCDEF0123456789\""), sha));
        assert!(etag_matches(Some("*"), sha));
        assert!(!etag_matches(Some("\"different\""), sha));
        assert!(!etag_matches(None, sha));
    }

    #[test]
    fn blocks_http_header_injection_and_unsafe_node_id() {
        let origin = parse_http_origin("http://127.0.0.1:8080").unwrap();
        let good_target = HubHttpUploadTarget {
            base_url: "http://127.0.0.1:8080".to_string(),
            bearer_token: Some("tok-clean".to_string()),
            node_id: "node-1".to_string(),
        };
        let hdr = build_put_request_headers(
            &origin,
            &good_target,
            "stream-1",
            "image/png\r\nX-Injected: evil",
            128,
            "\"sha256\"",
        )
        .unwrap();
        assert!(!hdr.contains("X-Injected"));
        assert!(hdr.contains("Content-Type: application/octet-stream\r\n"));

        let bad_node = HubHttpUploadTarget {
            node_id: "node-1 HTTP/1.1\r\nX-Evil: 1".to_string(),
            ..good_target.clone()
        };
        assert!(build_put_request_headers(
            &origin,
            &bad_node,
            "stream-1",
            "image/png",
            128,
            "\"sha\""
        )
        .is_err());

        let bad_tok = HubHttpUploadTarget {
            bearer_token: Some("tok\r\nX-Evil: 1".to_string()),
            ..good_target
        };
        assert!(build_put_request_headers(
            &origin,
            &bad_tok,
            "stream-1",
            "image/png",
            128,
            "\"sha\""
        )
        .is_err());
    }
}
