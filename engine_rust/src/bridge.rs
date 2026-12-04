//! Приём UDP-сигналов из Германии и буферизация в локальном Redis Executor.

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result};
use sha2::{Digest, Sha256};
use serde_json::{json, Value};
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

fn unix_time_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

fn signed_delta_us(started_at_unix_ns: u64, finished_at_unix_ns: u64) -> i64 {
    ((finished_at_unix_ns as i128 - started_at_unix_ns as i128) / 1_000)
        .clamp(i64::MIN as i128, i64::MAX as i128) as i64
}

fn enrich_payload(
    raw: &str,
    udp_received_at_unix_ns: u64,
    redis_enqueue_started_at_unix_ns: u64,
) -> (String, Option<String>, Option<u64>, Option<u64>) {
    let Ok(mut value) = serde_json::from_str::<Value>(raw) else {
        return (raw.to_owned(), None, None, None);
    };
    let Some(object) = value.as_object_mut() else {
        return (raw.to_owned(), None, None, None);
    };

    let signal_id = object
        .get("signal_id")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let listener_received_at_unix_ns = object
        .get("listener_received_at_unix_ns")
        .and_then(Value::as_u64);
    let listener_enqueue_started_at_unix_ns = object
        .get("listener_enqueue_started_at_unix_ns")
        .and_then(Value::as_u64);
    object.insert(
        "executor_udp_received_at_unix_ns".into(),
        json!(udp_received_at_unix_ns),
    );
    object.insert(
        "executor_redis_enqueue_started_at_unix_ns".into(),
        json!(redis_enqueue_started_at_unix_ns),
    );
    (
        serde_json::to_string(&value).unwrap_or_else(|_| raw.to_owned()),
        signal_id,
        listener_received_at_unix_ns,
        listener_enqueue_started_at_unix_ns,
    )
}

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
    let (ingress_tx, mut ingress_rx) =
        mpsc::channel::<(String, SocketAddr, u64)>(INGRESS_CAPACITY);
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
                Ok((size, peer)) => {
                    let udp_received_at_unix_ns = unix_time_ns();
                    match std::str::from_utf8(&buffer[..size]) {
                    Ok(raw) if !raw.trim().is_empty() => {
                        debug!(%peer, bytes = size, "UDP signal received");
                        let send = ingress_tx.send((raw.to_owned(), peer, udp_received_at_unix_ns));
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
                    }
                }
                Err(error) => {
                    error!(%error, "UDP receive failed");
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    });

    let client = redis::Client::open(redis_url.as_str()).context("invalid Redis URL")?;
    let mut connection: Option<redis::aio::Connection> = None;
    let mut pending: Option<(String, SocketAddr, u64)> = None;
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

        let Some((payload, peer, udp_received_at_unix_ns)) = pending.as_ref() else {
            continue;
        };
        let payload = payload.clone();
        let peer = *peer;
        let udp_received_at_unix_ns = *udp_received_at_unix_ns;
        let digest = hex::encode(Sha256::digest(payload.as_bytes()));
        let dedup_key = format!("signal_seen:{digest}");
        let redis_enqueue_started_at_unix_ns = unix_time_ns();
        let redis_enqueue_started = Instant::now();
        let (queued_payload, signal_id, listener_received_at_unix_ns, listener_enqueue_started_at_unix_ns) =
            enrich_payload(
                &payload,
                udp_received_at_unix_ns,
                redis_enqueue_started_at_unix_ns,
            );
        let result: redis::RedisResult<i64> = redis::cmd("EVAL")
            .arg(ENQUEUE_ONCE_SCRIPT)
            .arg(2)
            .arg(&dedup_key)
            .arg(&queue)
            .arg(SIGNAL_DEDUP_TTL_SEC)
            .arg(&queued_payload)
            .query_async(connection.as_mut().expect("Redis connection was created above"))
            .await;
        match result {
            Ok(inserted) => {
                if inserted == 1 {
                    let redis_enqueued_at_unix_ns = unix_time_ns();
                    let listener_to_udp_us = listener_received_at_unix_ns
                        .map(|started| signed_delta_us(started, udp_received_at_unix_ns));
                    info!(
                        signal_id = signal_id.as_deref().unwrap_or("unknown"),
                        listener_received_at_unix_ns = ?listener_received_at_unix_ns,
                        listener_enqueue_started_at_unix_ns = ?listener_enqueue_started_at_unix_ns,
                        executor_udp_received_at_unix_ns = udp_received_at_unix_ns,
                        executor_redis_enqueue_started_at_unix_ns = redis_enqueue_started_at_unix_ns,
                        executor_redis_enqueued_at_unix_ns = redis_enqueued_at_unix_ns,
                        listener_to_executor_udp_us = ?listener_to_udp_us,
                        executor_redis_enqueue_rtt_us = redis_enqueue_started.elapsed().as_micros() as u64,
                        "signal bridge timing"
                    );
                }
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
