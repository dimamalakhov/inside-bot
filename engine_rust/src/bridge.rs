//! Приём UDP-сигналов из Германии и буферизация в локальном Redis Executor.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

const INGRESS_CAPACITY: usize = 4_096;
const SIGNAL_DEDUP_TTL_SEC: u64 = 7 * 24 * 60 * 60;
const ENQUEUE_ONCE_SCRIPT: &str = "\
if redis.call('SET', KEYS[1], '1', 'NX', 'EX', ARGV[1]) then\n\
    redis.call('RPUSH', KEYS[2], ARGV[2])\n\
    return 1\n\
end\n\
return 0\n\
";

pub async fn run(
    port: u16,
    redis_url: String,
    queue: String,
    mut shutdown: watch::Receiver<bool>,
) -> Result<()> {
    let address = format!("0.0.0.0:{port}");
    let socket = Arc::new(UdpSocket::bind(&address)
        .await
        .with_context(|| format!("failed to bind UDP bridge on {address}"))?);
    let receiver_socket = socket.clone();
    let (ingress_tx, mut ingress_rx) = mpsc::channel::<(String, SocketAddr)>(INGRESS_CAPACITY);
    let mut receiver_shutdown = shutdown.clone();

    let receiver = tokio::spawn(async move {
        let mut buffer = [0u8; 65_507];
        loop {
            let received = tokio::select! {
                received = receiver_socket.recv_from(&mut buffer) => received,
                changed = receiver_shutdown.changed() => {
                    if changed.is_err() || *receiver_shutdown.borrow() { break; }
                    continue;
                }
            };

            match received {
                Ok((size, peer)) => match std::str::from_utf8(&buffer[..size]) {
                    Ok(raw) if !raw.trim().is_empty() => {
                        debug!(%peer, bytes = size, "UDP signal received");
                        let send = ingress_tx.send((raw.to_owned(), peer));
                        tokio::select! {
                            result = send => {
                                if result.is_err() { break; }
                            }
                            changed = receiver_shutdown.changed() => {
                                if changed.is_err() || *receiver_shutdown.borrow() { break; }
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(error) => warn!(%peer, %error, "UDP payload is not UTF-8"),
                },
                Err(error) => {
                    error!(%error, "UDP receive failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    });

    let client = redis::Client::open(redis_url.as_str()).context("invalid Redis URL")?;
    let mut connection: Option<redis::aio::Connection> = None;
    let mut pending: Option<(String, SocketAddr)> = None;
    let mut backoff = Duration::from_millis(200);
    info!(%address, %queue, "UDP bridge listening; forwarding signals to Redis queue");

    loop {
        if *shutdown.borrow() {
            break;
        }

        if pending.is_none() {
            tokio::select! {
                datagram = ingress_rx.recv() => match datagram {
                    Some(datagram) => pending = Some(datagram),
                    None => break,
                },
                changed = shutdown.changed() => {
                    if changed.is_err() || *shutdown.borrow() { break; }
                }
            }
        }

        if connection.is_none() {
            match client.get_async_connection().await {
                Ok(conn) => {
                    connection = Some(conn);
                    backoff = Duration::from_millis(200);
                }
                Err(error) => {
                    warn!(%error, retry_in_ms = backoff.as_millis(), "Redis queue connection failed");
                    tokio::select! {
                        _ = tokio::time::sleep(backoff) => {}
                        changed = shutdown.changed() => {
                            if changed.is_err() || *shutdown.borrow() { break; }
                        }
                    }
                    backoff = (backoff * 2).min(Duration::from_secs(10));
                    continue;
                }
            }
        }

        let Some((payload, peer)) = pending.as_ref() else {
            continue;
        };
        let payload = payload.clone();
        let peer = *peer;
        let digest = hex::encode(Sha256::digest(payload.as_bytes()));
        let dedup_key = format!("signal_seen:{digest}");
        let result: redis::RedisResult<i64> = redis::cmd("EVAL")
            .arg(ENQUEUE_ONCE_SCRIPT)
            .arg(2)
            .arg(&dedup_key)
            .arg(&queue)
            .arg(SIGNAL_DEDUP_TTL_SEC)
            .arg(&payload)
            .query_async(connection.as_mut().expect("Redis connection was created above"))
            .await;
        match result {
            Ok(inserted) => {
                let acknowledgement = format!("ACK:{digest}");
                match socket.send_to(acknowledgement.as_bytes(), peer).await {
                    Ok(sent) if sent == acknowledgement.len() => {
                        debug!(queue = %queue, inserted = inserted == 1, "signal stored and acknowledged");
                        pending = None;
                        backoff = Duration::from_millis(200);
                    }
                    Ok(sent) => {
                        warn!(sent, peer = %peer, "short UDP acknowledgement send; retrying");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(10));
                    }
                    Err(error) => {
                        warn!(%error, peer = %peer, "UDP acknowledgement failed; retrying");
                        tokio::time::sleep(backoff).await;
                        backoff = (backoff * 2).min(Duration::from_secs(10));
                    }
                }
            }
            Err(error) => {
                warn!(%error, "Redis queue write failed; retaining UDP signal for retry");
                connection = None;
                tokio::select! {
                    _ = tokio::time::sleep(backoff) => {}
                    changed = shutdown.changed() => {
                        if changed.is_err() || *shutdown.borrow() { break; }
                    }
                }
                backoff = (backoff * 2).min(Duration::from_secs(10));
            }
        }
    }

    receiver.abort();
    let _ = receiver.await;
    info!(pending = pending.is_some(), "UDP bridge stopped");
    Ok(())
}
