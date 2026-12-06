//! Signal -> order orchestration.
//!
//! The hot path is: parse (no allocation beyond the symbol) -> local dedup ->
//! one signed `order.place` per account, all in parallel -> protective bracket
//! from the fill data that came back in the same response.
//!
//! Nothing in this path waits for Redis except the optional cross-process
//! duplicate lock, which runs inside the per-signal task rather than inline.

use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tracing::{debug, error, info, warn};

use crate::binance_ws::{BinanceWsClient, OrderSpec, TpSlManager};
use crate::cache::MarketCache;
use crate::config::Config;
use crate::dedup::Deduplicator;
use crate::exchange_info::ExchangeInfoCache;
use crate::math::{
    adjust_quantity_for_filters, calculate_notional, format_quantity, notional_for_quantity,
    price_scaled_to_f64, price_to_scaled, quantity_from_notional, scaled_to_f64,
    validate_order,
};
use crate::metrics::Metrics;
use crate::signal::{self, ParsedSignal};
use crate::types::{Side, SymbolFilters, TickerData, TpSlParams};

fn unix_time_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
        .min(u64::MAX as u128) as u64
}

fn signed_delta_us(started_at_unix_ns: Option<u64>, finished_at_unix_ns: u64) -> Option<i64> {
    started_at_unix_ns.map(|started| {
        ((finished_at_unix_ns as i128 - started as i128) / 1_000)
            .clamp(i64::MIN as i128, i64::MAX as i128) as i64
    })
}

/// One tradable account: its WS session, protective-order manager and the
/// index of its balance slot in the cache.
#[derive(Clone)]
pub struct AccountHandle {
    pub name: String,
    pub index: usize,
    pub client: Arc<BinanceWsClient>,
    pub tp_sl: Arc<TpSlManager>,
}

pub struct TradeExecutor {
    cfg: Arc<Config>,
    cache: Arc<MarketCache>,
    exchange: Arc<ExchangeInfoCache>,
    accounts: Vec<AccountHandle>,
    redis: redis::aio::MultiplexedConnection,
    dedup: Arc<Deduplicator>,
    metrics: Arc<Metrics>,
}

impl TradeExecutor {
    pub fn new(
        cfg: Arc<Config>,
        cache: Arc<MarketCache>,
        exchange: Arc<ExchangeInfoCache>,
        accounts: Vec<(String, Arc<BinanceWsClient>)>,
        redis: redis::aio::MultiplexedConnection,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        let tp_sl_params = TpSlParams {
            tp_bps: cfg.tp_bps,
            sl_bps: cfg.sl_bps,
        };

        let accounts = accounts
            .into_iter()
            .map(|(name, client)| {
                let index = cache.account_index(&name).unwrap_or(0);
                let tp_sl = TpSlManager::new(client.clone(), tp_sl_params);
                AccountHandle {
                    name,
                    index,
                    client,
                    tp_sl,
                }
            })
            .collect();

        Arc::new(Self {
            dedup: Deduplicator::new(cfg.duplicate_signal_lock_sec),
            cfg,
            cache,
            exchange,
            accounts,
            redis,
            metrics,
        })
    }

    pub fn accounts(&self) -> &[AccountHandle] {
        &self.accounts
    }

    pub fn deduplicator(&self) -> &Arc<Deduplicator> {
        &self.dedup
    }

    /// Entry point for a listener payload. Work runs asynchronously per signal.
    pub async fn handle_signal(self: &Arc<Self>, raw: String) {
        let Some(parsed) = signal::parse(&raw) else {
            Metrics::inc(&self.metrics.invalid_signals);
            debug!(payload = %raw, "ignored non-signal payload");
            return;
        };

        Metrics::inc(&self.metrics.signals);

        if let Some(base_symbol) = self.cfg.excluded_base_symbol(&parsed.symbol) {
            info!(
                signal_id = parsed.signal_id.as_deref().unwrap_or("unknown"),
                symbol = %parsed.symbol,
                base_symbol = %base_symbol,
                side = %parsed.side,
                "excluded symbol signal skipped"
            );
            return;
        }

        if !self.dedup.check_and_mark(
            parsed.signal_id.as_deref(),
            &parsed.symbol,
            parsed.side,
        ) {
            Metrics::inc(&self.metrics.duplicates);
            debug!(symbol = %parsed.symbol, side = %parsed.side, "duplicate signal suppressed");
            return;
        }
        if parsed.signal_id.is_none() {
            self.dedup.remove_opposite(&parsed.symbol, parsed.side);
        }

        let executor_handler_started_at_unix_ns = unix_time_ns();
        info!(
            signal_id = parsed.signal_id.as_deref().unwrap_or("unknown"),
            symbol = %parsed.symbol,
            side = %parsed.side,
            telegram_message_at_unix_ns = ?parsed.timing.telegram_message_at_unix_ns,
            listener_received_at_unix_ns = ?parsed.timing.listener_received_at_unix_ns,
            listener_enqueue_started_at_unix_ns = ?parsed.timing.listener_enqueue_started_at_unix_ns,
            executor_udp_received_at_unix_ns = ?parsed.timing.executor_udp_received_at_unix_ns,
            executor_redis_enqueue_started_at_unix_ns = ?parsed.timing.executor_redis_enqueue_started_at_unix_ns,
            executor_handler_started_at_unix_ns,
            listener_to_executor_handler_us = ?signed_delta_us(
                parsed.timing.listener_received_at_unix_ns,
                executor_handler_started_at_unix_ns,
            ),
            executor_udp_to_handler_us = ?signed_delta_us(
                parsed.timing.executor_udp_received_at_unix_ns,
                executor_handler_started_at_unix_ns,
            ),
            executor_queue_wait_us = ?signed_delta_us(
                parsed.timing.executor_redis_enqueue_started_at_unix_ns,
                executor_handler_started_at_unix_ns,
            ),
            "signal timing"
        );

        let executor = self.clone();
        tokio::spawn(async move { executor.process(parsed).await });
    }

    async fn process(self: Arc<Self>, parsed: ParsedSignal) {
        let symbol: Arc<str> = Arc::from(parsed.symbol.as_str());
        let side = parsed.side;
        let signal_id = parsed.signal_id.as_deref().map(Arc::<str>::from);
        let listener_received_at_unix_ns = parsed.timing.listener_received_at_unix_ns;

        match self.acquire_redis_lock(&parsed).await {
            Ok(true) => {
                if parsed.signal_id.is_none() {
                    self.release_redis_lock_opposite(&symbol, side);
                }
            }
            Ok(false) => {
                Metrics::inc(&self.metrics.duplicates);
                debug!(symbol = %symbol, side = %side, "duplicate signal (redis lock)");
                return;
            }
            Err(e) => {
                // Redis trouble must not stop trading: local dedup already
                // filtered repeated packets in this process.
                warn!(error = %e, "redis dedup lock failed, continuing");
            }
        }

        let Some(ticker) = self.resolve_ticker(&symbol).await else {
            Metrics::inc(&self.metrics.no_ticker);
            warn!(symbol = %symbol, "no ticker data, signal skipped");
            return;
        };

        let Some(filters) = self.exchange.get(&symbol) else {
            Metrics::inc(&self.metrics.no_filters);
            warn!(symbol = %symbol, "symbol is not in exchangeInfo, signal skipped");
            return;
        };

        let started = Instant::now();
        let mut tasks = Vec::with_capacity(self.accounts.len());
        for account in &self.accounts {
            let account = account.clone();
            let executor = self.clone();
            let symbol = symbol.clone();
            let signal_id = signal_id.clone();
            tasks.push(tokio::spawn(async move {
                executor
                    .execute_for_account(
                        account,
                        symbol,
                        side,
                        ticker,
                        filters,
                        signal_id,
                        listener_received_at_unix_ns,
                    )
                    .await;
            }));
        }

        for task in tasks {
            if let Err(e) = task.await {
                error!(error = %e, "account task panicked");
            }
        }

        debug!(
            symbol = %symbol,
            side = %side,
            accounts = self.accounts.len(),
            fanout_us = started.elapsed().as_micros() as u64,
            "signal fan-out complete"
        );
    }

    async fn execute_for_account(
        self: Arc<Self>,
        account: AccountHandle,
        symbol: Arc<str>,
        side: Side,
        ticker: TickerData,
        filters: SymbolFilters,
        signal_id: Option<Arc<str>>,
        listener_received_at_unix_ns: Option<u64>,
    ) {
        let balance = self.cache.balance_scaled(account.index);
        if balance == 0 {
            Metrics::inc(&self.metrics.no_balance);
            debug!(account = %account.name, symbol = %symbol, "zero balance, account skipped");
            return;
        }

        let price = price_to_scaled(ticker.last);
        if price == 0 {
            Metrics::inc(&self.metrics.no_ticker);
            return;
        }

        let leverage = ticker.leverage.max(1);
        let notional = calculate_notional(balance, self.cfg.trade_allocation_bps, leverage);
        let qty = adjust_quantity_for_filters(quantity_from_notional(notional, price), &filters);
        let actual_notional = notional_for_quantity(qty, price);

        if !validate_order(actual_notional, qty, &filters) {
            Metrics::inc(&self.metrics.below_min);
            debug!(
                account = %account.name,
                symbol = %symbol,
                notional_usdt = scaled_to_f64(actual_notional),
                qty = %format_quantity(qty, &filters),
                min_notional_usdt = scaled_to_f64(filters.min_notional),
                "order below exchange minimums, skipped"
            );
            return;
        }

        let quantity = format_quantity(qty, &filters);

        let started = Instant::now();
        let order_request_started_at_unix_ns = unix_time_ns();
        let result = account
            .client
            .place(OrderSpec::market(&symbol, side, quantity.clone()))
            .await;

        match result {
            Ok(order) => {
                let rtt_us = started.elapsed().as_micros() as u64;
                let order_response_at_unix_ns = unix_time_ns();
                Metrics::inc(&self.metrics.orders_ok);
                self.metrics.observe_latency(rtt_us);

                info!(
                    signal_id = signal_id.as_deref().unwrap_or("unknown"),
                    account = %account.name,
                    symbol = %symbol,
                    side = %side,
                    qty = %quantity,
                    order_id = order.order_id,
                    status = %order.status,
                    filled = order.is_filled(),
                    avg_price = %order.avg_price,
                    order_request_started_at_unix_ns,
                    order_response_at_unix_ns,
                    listener_to_order_response_us = ?signed_delta_us(
                        listener_received_at_unix_ns,
                        order_response_at_unix_ns,
                    ),
                    rtt_us,
                    "order accepted"
                );

                let fill = match order.fill() {
                    Some(fill) => {
                        Metrics::inc(&self.metrics.fast_fills);
                        Some(fill)
                    }
                    None => {
                        // Filled asynchronously (rare for MARKET): resolve the
                        // price out of band before arming the bracket.
                        let polled = self.poll_fill(&account, &symbol, order.order_id).await;
                        if polled.is_some() {
                            Metrics::inc(&self.metrics.polled_fills);
                        }
                        polled
                    }
                };

                match fill {
                    Some((avg_price, executed_qty)) => {
                        self.spawn_bracket(
                            account,
                            symbol,
                            side,
                            avg_price,
                            executed_qty,
                            filters,
                            signal_id.clone(),
                        )
                    }
                    None => warn!(
                        account = %account.name,
                        symbol = %symbol,
                        order_id = order.order_id,
                        "fill not reported, TP/SL not armed - check manually"
                    ),
                }
            }
            Err(e) => {
                Metrics::inc(&self.metrics.orders_failed);
                error!(
                    signal_id = signal_id.as_deref().unwrap_or("unknown"),
                    account = %account.name,
                    symbol = %symbol,
                    side = %side,
                    qty = %quantity,
                    error = %e,
                    "order rejected"
                );
            }
        }
    }

    /// Places TP and SL without blocking the order path.
    fn spawn_bracket(
        &self,
        account: AccountHandle,
        symbol: Arc<str>,
        side: Side,
        avg_price: u64,
        executed_qty: u64,
        filters: SymbolFilters,
        signal_id: Option<Arc<str>>,
    ) {
        let metrics = self.metrics.clone();
        let tp_sl = account.tp_sl.clone();
        let account_name = account.name.clone();

        tokio::spawn(async move {
            let bracket = tp_sl
                .place_bracket(&symbol, side, avg_price, executed_qty, &filters)
                .await;

            if bracket.all_ok() {
                Metrics::inc(&metrics.tpsl_ok);
                info!(
                    account = %account_name,
                    signal_id = signal_id.as_deref().unwrap_or("unknown"),
                    symbol = %symbol,
                    avg_price = price_scaled_to_f64(avg_price),
                    qty = %format_quantity(executed_qty, &filters),
                    "TP/SL armed"
                );
            } else if bracket.tp_ok || bracket.sl_ok {
                Metrics::inc(&metrics.tpsl_partial);
                error!(
                    account = %account_name,
                    signal_id = signal_id.as_deref().unwrap_or("unknown"),
                    symbol = %symbol,
                    tp_error = ?bracket.tp_error,
                    sl_error = ?bracket.sl_error,
                    "TP/SL only partially armed - naked position risk"
                );
            } else {
                Metrics::inc(&metrics.tpsl_failed);
                error!(
                    account = %account_name,
                    signal_id = signal_id.as_deref().unwrap_or("unknown"),
                    symbol = %symbol,
                    tp_error = ?bracket.tp_error,
                    sl_error = ?bracket.sl_error,
                    "TP/SL placement failed - naked position risk"
                );
            }
        });
    }

    async fn poll_fill(
        &self,
        account: &AccountHandle,
        symbol: &str,
        order_id: u64,
    ) -> Option<(u64, u64)> {
        for attempt in 0..self.cfg.fill_poll_attempts.max(1) {
            if attempt > 0 {
                tokio::time::sleep(Duration::from_millis(self.cfg.fill_poll_interval_ms)).await;
            }
            match account.client.get_order_status(symbol, order_id).await {
                Ok(status) => {
                    if let Some(fill) = status.fill() {
                        return Some(fill);
                    }
                    debug!(
                        order_id,
                        status = %status.status,
                        executed = %status.executed_qty,
                        "waiting for fill"
                    );
                }
                Err(e) => debug!(order_id, error = %e, "order.status failed"),
            }
        }
        None
    }

    /// Fast path: use the cached price when fresh, otherwise do a single HGET.
    async fn resolve_ticker(&self, symbol: &str) -> Option<TickerData> {
        let max_age = Duration::from_millis(self.cfg.max_ticker_age_ms);
        if let Some(ticker) = self.cache.ticker(symbol) {
            match self.cache.ticker_age(symbol) {
                Some(age) if age <= max_age => return Some(ticker),
                _ => debug!(symbol, "cached ticker is stale, refetching"),
            }
        }
        let mut connection = self.redis.clone();
        self.cache
            .fetch_ticker(&mut connection, &self.cfg.tickers_hash, symbol)
            .await
    }

    /// Locks by Telegram message ID; legacy raw text falls back to symbol/side.
    async fn acquire_redis_lock(&self, signal: &ParsedSignal) -> redis::RedisResult<bool> {
        let key = match signal.signal_id.as_deref() {
            Some(id) => format!("processed_signal:id:{id}"),
            None => format!("processed_signal:{}_{}", signal.symbol, signal.side.as_str()),
        };
        let mut connection = self.redis.clone();
        let reply: Option<String> = redis::cmd("SET")
            .arg(&key)
            .arg(1u8)
            .arg("NX")
            .arg("EX")
            .arg(self.cfg.duplicate_signal_lock_sec)
            .query_async(&mut connection)
            .await?;
        Ok(reply.is_some())
    }

    fn release_redis_lock_opposite(&self, symbol: &str, side: Side) {
        let key = format!("processed_signal:{}_{}", symbol, side.opposite().as_str());
        let mut connection = self.redis.clone();
        tokio::spawn(async move {
            let result: redis::RedisResult<i64> =
                redis::cmd("DEL").arg(&key).query_async(&mut connection).await;
            if let Err(e) = result {
                debug!(error = %e, "could not clear opposite dedup key");
            }
        });
    }

    pub async fn shutdown(&self) {
        for account in &self.accounts {
            account.client.shutdown().await;
        }
        info!("trade executor stopped");
    }
}
