//! Ultra-low-latency Binance Futures signal executor.
//!
//! Startup sequence:
//!   1. read `.env` + `config/api_keys.json`
//!   2. verify Redis, load exchangeInfo
//!   3. open one WebSocket API session per trading account
//!   4. warm the price/balance caches
//!   5. receive Telegram signals from the Germany listener over UDP

mod binance_ws;
mod bridge;
mod cache;
mod config;
mod dedup;
mod exchange_info;
mod executor;
mod math;
mod metrics;
mod queue;
mod selftest;
mod signal;
mod types;

use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{Context, Result};
use tokio::sync::{mpsc, watch};
use tracing::{error, info, warn};
use tracing_subscriber::EnvFilter;

use crate::binance_ws::BinanceWsClient;
use crate::cache::{balances_loop, check_redis, tickers_loop, wait_for_balances, MarketCache};
use crate::config::Config;
use crate::exchange_info::ExchangeInfoCache;
use crate::executor::TradeExecutor;
use crate::metrics::Metrics;
use crate::types::ApiKeysConfig;

const SIGNAL_CHANNEL_CAPACITY: usize = 4_096;

#[tokio::main]
async fn main() -> Result<()> {
    dotenv::dotenv().ok();

    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.iter().any(|arg| arg == "--help" || arg == "-h") {
        print_help();
        return Ok(());
    }
    if args.iter().any(|arg| arg == "--selftest") {
        return selftest::run();
    }

    init_tracing();

    let cfg = Arc::new(Config::from_env()?);
    print_banner(&cfg);

    // ---- Redis ----------------------------------------------------------
    check_redis(&cfg.redis_url)
        .await
        .with_context(|| format!("Redis is not reachable at {}", cfg.redis_url))?;
    info!("✅ Redis reachable");

    let redis_client = redis::Client::open(cfg.redis_url.as_str()).context("invalid Redis URL")?;

    // ---- accounts -------------------------------------------------------
    let accounts = load_accounts()?;
    let account_names: Vec<String> = accounts.iter().map(|a| a.owner.clone()).collect();
    info!(
        count = accounts.len(),
        names = ?account_names,
        "✅ trading accounts loaded"
    );

    // ---- exchangeInfo ---------------------------------------------------
    let http = reqwest::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .context("failed to build HTTP client")?;
    let exchange_info = ExchangeInfoCache::load(&http, &cfg.rest_base_url).await?;

    // ---- WS sessions ----------------------------------------------------
    let mut clients: Vec<(String, Arc<BinanceWsClient>)> = Vec::with_capacity(accounts.len());
    for account in &accounts {
        let client = BinanceWsClient::new(
            account.public.clone(),
            account.private.clone(),
            cfg.ws_api_url.clone(),
            Duration::from_millis(cfg.order_timeout_ms),
            cfg.recv_window_ms,
        );
        clients.push((account.owner.clone(), client));
    }
    wait_for_connections(&clients, Duration::from_secs(10)).await;

    // ---- caches ---------------------------------------------------------
    let cache = MarketCache::new(account_names);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    tokio::spawn(tickers_loop(cache.clone(), cfg.clone(), shutdown_rx.clone()));
    tokio::spawn(balances_loop(
        cache.clone(),
        cfg.clone(),
        shutdown_rx.clone(),
    ));

    if wait_for_balances(&cache, Duration::from_secs(5)).await {
        info!("✅ balances cached");
        for (idx, name) in cache.accounts().iter().enumerate() {
            info!(account = %name, balance_usdt = cache.balance(idx), "account balance");
        }
    } else {
        warn!("⚠️ no balances yet - orders will be skipped until `balance:<owner>` appears in Redis");
    }

    // ---- executor -------------------------------------------------------
    let redis_conn = redis_client
        .get_multiplexed_tokio_connection()
        .await
        .context("failed to open a multiplexed Redis connection")?;

    let metrics = Metrics::new();
    let executor = TradeExecutor::new(
        cfg.clone(),
        cache.clone(),
        exchange_info.clone(),
        clients.clone(),
        redis_conn,
        metrics.clone(),
    );

    spawn_background_tasks(
        &cfg,
        &executor,
        &metrics,
        &cache,
        &exchange_info,
        &shutdown_rx,
    )
    .await?;

    // ---- signal queue and UDP input -------------------------------------
    let (signal_tx, mut signal_rx) = mpsc::channel::<String>(SIGNAL_CHANNEL_CAPACITY);
    {
        let queue_tx = signal_tx.clone();
        let redis_url = cfg.redis_url.clone();
        let queue_name = cfg.queue_name.clone();
        let queue_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            queue::run(redis_url, queue_name, queue_tx, queue_shutdown).await;
        });
    }
    {
        let bridge_port = cfg.bridge_port;
        let redis_url = cfg.redis_url.clone();
        let queue_name = cfg.queue_name.clone();
        let bridge_shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            if let Err(e) = bridge::run(bridge_port, redis_url, queue_name, bridge_shutdown).await {
                error!(error = %e, "UDP bridge stopped - signal input unavailable");
            }
        });
    }
    drop(signal_tx);

    info!(
        udp_port = cfg.bridge_port,
        accounts = executor.accounts().len(),
        "🎯 engine fully operational - waiting for signals"
    );

    // ---- dispatch loop --------------------------------------------------
    loop {
        tokio::select! {
            payload = signal_rx.recv() => {
                match payload {
                    Some(raw) => executor.handle_signal(raw).await,
                    None => {
                        warn!("all signal sources stopped");
                        break;
                    }
                }
            }
            _ = tokio::signal::ctrl_c() => {
                info!("🛑 shutdown requested");
                break;
            }
        }
    }

    // ---- shutdown -------------------------------------------------------
    let _ = shutdown_tx.send(true);
    executor.shutdown().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    info!(metrics = %metrics.snapshot(), "✅ shutdown complete");
    Ok(())
}

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_target(false)
        .compact()
        .try_init();
}

fn print_help() {
    println!(
        "rust_trader — исполнитель сигналов Binance Futures\n\n\
         ИСПОЛЬЗОВАНИЕ:\n    rust_trader [--selftest]\n\n\
         ПАРАМЕТРЫ:\n    \
         --selftest   выполнить автономную проверку и завершить работу\n    \
         --help       показать эту справку\n\n\
         ПЕРЕМЕННЫЕ ОКРУЖЕНИЯ (см. .env):\n    \
         TRADE_ALLOCATION_PERCENT, TP_PERCENT, SL_PERCENT\n    \
         Binance API закреплён за Production; сигналы принимаются по UDP/5005\n    \
         Защитные STOP и TAKE_PROFIT выставляются условными лимитными ордерами"
    );
}

fn print_banner(cfg: &Config) {
    info!("🚀 rust_trader {} - ultra-low-latency mode", env!("CARGO_PKG_VERSION"));
    info!("{}", cfg.summary());
    info!(
        "   allocation={:.2}%  tp={:.2}%  sl={:.2}%",
        cfg.trade_allocation_bps as f64 / 100.0,
        cfg.tp_bps as f64 / 100.0,
        cfg.sl_bps as f64 / 100.0
    );
}

fn load_accounts() -> Result<Vec<types::AccountConfig>> {
    let path = "config/api_keys.json";
    let raw = std::fs::read_to_string(path)
        .with_context(|| format!("не удалось прочитать ключи Binance из {path}"))?;
    let keys: ApiKeysConfig =
        serde_json::from_str(&raw).context("не удалось разобрать JSON с ключами Binance")?;
    let accounts = keys.trading_accounts();
    if accounts.is_empty() {
        anyhow::bail!(
            "в {path} нет торговых аккаунтов (группы founders/friends/clients пусты)"
        );
    }
    Ok(accounts)
}

async fn wait_for_connections(clients: &[(String, Arc<BinanceWsClient>)], timeout: Duration) {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if clients.iter().all(|(_, client)| client.is_connected()) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    let connected = clients
        .iter()
        .filter(|(_, client)| client.is_connected())
        .count();
    if connected == clients.len() {
        info!(connected, "✅ all WS API sessions connected");
    } else {
        warn!(
            connected,
            total = clients.len(),
            "⚠️ some WS API sessions are not connected yet (they reconnect in the background)"
        );
        for (name, client) in clients {
            if !client.is_connected() {
                warn!(account = %name, "WS API session pending");
            }
        }
    }
}

async fn spawn_background_tasks(
    cfg: &Arc<Config>,
    executor: &Arc<TradeExecutor>,
    metrics: &Arc<Metrics>,
    cache: &Arc<MarketCache>,
    exchange_info: &Arc<ExchangeInfoCache>,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<()> {
    // Dedup TTL sweeper.
    {
        let dedup = executor.deduplicator().clone();
        let mut shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(30));
            loop {
                tokio::select! {
                    _ = tick.tick() => dedup.sweep(),
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() { break; }
                    }
                }
            }
        });
    }

    // Heartbeat: counters plus cache/connection health.
    {
        let metrics = metrics.clone();
        let executor = executor.clone();
        let cache = cache.clone();
        let symbol_count = exchange_info.len();
        let mut shutdown = shutdown_rx.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(60));
            loop {
                tokio::select! {
                    _ = tick.tick() => {
                        let mut requests = 0u64;
                        let mut responses = 0u64;
                        let mut pending = 0usize;
                        for account in executor.accounts() {
                            let (sent, seen) = account.client.stats();
                            requests += sent;
                            responses += seen;
                            pending += account.client.pending_requests();
                        }
                        info!(
                            metrics = %metrics.snapshot(),
                            symbols = symbol_count,
                            tickers = cache.tickers_len(),
                            dedup_entries = executor.deduplicator().len(),
                            ws_pending = pending,
                            ws_requests = requests,
                            ws_responses = responses,
                            "heartbeat"
                        );
                    }
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() { break; }
                    }
                }
            }
        });
    }

    info!("✅ background tasks started");
    Ok(())
}
