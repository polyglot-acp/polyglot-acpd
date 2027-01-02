mod acp_peer;
mod acp_protocol;
mod delivery;
mod engine;
mod process;

use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};
use yingzao_envelope::{Envelope, EnvelopeFrameDecoder, MAX_SAFE_JS_INT};

use crate::delivery::create_outbound_channels;
use crate::engine::Engine;

/// Fixed stdin read chunk size (16 KiB) bounding per-read allocation before
/// framing length checks run.
const STDIN_READ_CHUNK_BYTES: usize = 16 * 1024;

/// Bounded inbound command queue from stdin reader to the engine event loop.
const INBOUND_CMD_CAP: usize = 64;

/// Maximum time a single outbound `stdout` write/flush may block before
/// treating the host pipe as wedged and triggering clean child-tree teardown.
const STDOUT_WRITE_TIMEOUT: Duration = Duration::from_secs(2);

#[tokio::main]
async fn main() {
    let boot_epoch = match parse_boot_epoch() {
        Ok(e) => e,
        Err(msg) => {
            eprintln!("yingzao-acpd: {msg}");
            std::process::exit(2);
        }
    };

    let (outbound, mut fact_rx, mut live_rx) = create_outbound_channels();
    let (inbound_tx, inbound_rx) = mpsc::channel::<Envelope>(INBOUND_CMD_CAP);
    let (writer_dead_tx, writer_dead_rx) = oneshot::channel::<()>();

    // Outbound binary frame writer: prioritizes durable facts over droppable
    // live deltas and enforces a bounded timeout on ACTUAL stdout writes so
    // even a single pipe-blocking frame triggers fatal_abort instead of hanging.
    let writer_handle = tokio::spawn(async move {
        let mut stdout = tokio::io::stdout();
        let mut failed = false;
        loop {
            let bytes = tokio::select! {
                biased;
                maybe_fact = fact_rx.recv() => match maybe_fact {
                    Some(b) => b,
                    None => break,
                },
                maybe_live = live_rx.recv() => match maybe_live {
                    Some(b) => b,
                    None => break,
                },
            };
            let write_res = tokio::time::timeout(STDOUT_WRITE_TIMEOUT, async {
                stdout.write_all(&bytes).await?;
                stdout.flush().await
            })
            .await;
            if write_res.map_or(true, |r| r.is_err()) {
                failed = true;
                break;
            }
        }
        if failed {
            let _ = writer_dead_tx.send(());
        }
    });

    // Inbound binary frame reader: stops and closes channel on EOF or corrupt frame.
    tokio::spawn(async move {
        let mut stdin = tokio::io::stdin();
        let mut decoder = EnvelopeFrameDecoder::default();
        let mut buf = vec![0u8; STDIN_READ_CHUNK_BYTES];
        loop {
            match stdin.read(&mut buf).await {
                Ok(0) | Err(_) => break,
                Ok(n) => match decoder.add_chunk(&buf[..n]) {
                    Ok(envelopes) => {
                        for env in envelopes {
                            if inbound_tx.send(env).await.is_err() {
                                return;
                            }
                        }
                    }
                    Err(err) => {
                        eprintln!("yingzao-acpd: fatal inbound framing error: {err}");
                        break;
                    }
                },
            }
        }
    });

    let engine = Engine::new(boot_epoch, outbound);
    let fatal_abort = engine.run(inbound_rx, writer_dead_rx).await;

    let _ = tokio::time::timeout(Duration::from_millis(250), writer_handle).await;
    // Exit explicitly after child process-tree teardown so a host-stalled
    // blocking stdout WriteFile thread cannot hang tokio::Runtime::drop().
    std::process::exit(if fatal_abort { 1 } else { 0 });
}

fn parse_boot_epoch() -> Result<u64, String> {
    let mut args = std::env::args().skip(1);
    let mut boot_epoch: Option<u64> = None;
    while let Some(arg) = args.next() {
        if arg == "--boot-epoch" {
            let val = args
                .next()
                .ok_or_else(|| "--boot-epoch requires a positive integer".to_string())?;
            let parsed = val
                .parse::<u64>()
                .map_err(|_| format!("invalid --boot-epoch value: {val}"))?;
            if parsed == 0 || parsed > MAX_SAFE_JS_INT {
                return Err(format!("--boot-epoch must be in [1, {MAX_SAFE_JS_INT}]"));
            }
            boot_epoch = Some(parsed);
        } else {
            return Err(format!("unknown argument: {arg}"));
        }
    }
    boot_epoch.ok_or_else(|| "missing required --boot-epoch <u64>".to_string())
}
