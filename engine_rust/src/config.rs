//! Environment configuration.
//!
//! Production configuration: only position size, take profit and stop loss
//! are user-tunable. Infrastructure and exchange endpoints are fixed by the
//! deployment layout.

use std::env;

const PRODUCTION_BINANCE_WS_API_URL: &str = "wss://ws-fapi.binance.com/ws-fapi/v1";
const PRODUCTION_BINANCE_REST_API_URL: &str = "https://fapi.binance.com";

fn var(name: &str) -> Option<String> {
    match env::var(name) {
        Ok(v) if !v.trim().is_empty() => Some(v.trim().to_string()),
        _ => None,
    }
}

fn percent_to_bps(name: &str, maximum: f64) -> anyhow::Result<u64> {
    let raw = var(name).ok_or_else(|| anyhow::anyhow!("не задан обязательный параметр {name}"))?;
    let percent = raw
        .parse::<f64>()
        .map_err(|_| anyhow::anyhow!("{name} должен быть числом, получено {raw:?}"))?;
    if !percent.is_finite() || percent <= 0.0 || percent > maximum {
        anyhow::bail!("{name} должен быть больше 0 и не превышать {maximum}");
    }
    let bps = (percent * 100.0).round() as u64;
    if bps == 0 {
        anyhow::bail!("{name} слишком мал: минимальное значение — 0,01%");
    }
    Ok(bps)
}

fn excluded_base_symbols() -> Vec<String> {
    let raw = var("EXCLUDED_BASE_SYMBOLS").unwrap_or_else(|| {
        "BTC,ETH,USDT,USDC,BNB,XRP,SOL,TRX,HYPE,ZEC".to_string()
    });
    let mut symbols: Vec<String> = raw
        .split(',')
        .map(|symbol| symbol.trim().trim_start_matches(['#', '$']).to_ascii_uppercase())
        .filter(|symbol| {
            !symbol.is_empty() && symbol.chars().all(|character| character.is_ascii_alphanumeric())
        })
        .collect();
    symbols.sort_unstable();
    symbols.dedup();
    symbols
}

#[derive(Debug, Clone)]
pub struct Config {
    // ---- Redis -----------------------------------------------------------
    pub redis_url: String,
    pub tickers_hash: String,
    pub balances_hash: String,
    pub balance_key_prefix: String,
    pub duplicate_signal_lock_sec: u64,
    pub queue_name: String,

    // ---- Binance ---------------------------------------------------------
    pub ws_api_url: String,
    pub rest_base_url: String,
    pub recv_window_ms: u64,
    pub order_timeout_ms: u64,

    // ---- Trading ---------------------------------------------------------
    pub trade_allocation_bps: u64,
    pub tp_bps: u64,
    pub sl_bps: u64,
    pub excluded_base_symbols: Vec<String>,

    // ---- Bridge (EU -> Tokyo UDP) ----------------------------------------
    pub bridge_port: u16,

    // ---- Cache -----------------------------------------------------------
    pub ticker_update_interval_ms: u64,
    pub balance_update_interval_ms: u64,
    pub max_ticker_age_ms: u64,
    pub fill_poll_attempts: u32,
    pub fill_poll_interval_ms: u64,
}

impl Config {
    pub fn from_env() -> anyhow::Result<Self> {
        Ok(Self {
            redis_url: "redis://redis:6379/0".to_string(),
            tickers_hash: "futures_tickers".to_string(),
            balances_hash: "futures_balances".to_string(),
            balance_key_prefix: "balance:".to_string(),
            duplicate_signal_lock_sec: 7 * 24 * 60 * 60,
            queue_name: "trade_queue".to_string(),

            ws_api_url: PRODUCTION_BINANCE_WS_API_URL.to_string(),
            rest_base_url: PRODUCTION_BINANCE_REST_API_URL.to_string(),
            recv_window_ms: 5_000,
            order_timeout_ms: 3_000,

            trade_allocation_bps: percent_to_bps("TRADE_ALLOCATION_PERCENT", 100.0)?,
            tp_bps: percent_to_bps("TP_PERCENT", 5_000.0)?,
            sl_bps: percent_to_bps("SL_PERCENT", 5_000.0)?,
            excluded_base_symbols: excluded_base_symbols(),

            bridge_port: 5005,

            ticker_update_interval_ms: 100,
            balance_update_interval_ms: 500,
            max_ticker_age_ms: 2_000,
            fill_poll_attempts: 10,
            fill_poll_interval_ms: 150,
        })
    }

    /// Human-readable summary printed on startup (never contains secrets).
    pub fn summary(&self) -> String {
        format!(
            "binance=production allocation={}bps tp={}bps sl={}bps excluded_base_symbols={:?} | \
             redis={} queue={} tickers={} balances={} prefix={}* | ws={} | bridge_udp={}",
            self.trade_allocation_bps,
            self.tp_bps,
            self.sl_bps,
            self.excluded_base_symbols,
            self.redis_url,
            self.queue_name,
            self.tickers_hash,
            self.balances_hash,
            self.balance_key_prefix,
            self.ws_api_url,
            self.bridge_port,
        )
    }

    pub fn balance_key(&self, owner: &str) -> String {
        format!("{}{}", self.balance_key_prefix, owner)
    }

    pub fn excluded_base_symbol<'a>(&'a self, symbol: &str) -> Option<&'a str> {
        let base = ["USDT", "USDC", "BUSD", "FDUSD"]
            .iter()
            .find_map(|quote| symbol.strip_suffix(quote))
            .unwrap_or(symbol);
        self.excluded_base_symbols
            .iter()
            .find(|excluded| excluded.as_str() == base)
            .map(String::as_str)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn balance_key_uses_prefix() {
        let cfg = Config {
            redis_url: String::new(),
            tickers_hash: "futures_tickers".into(),
            balances_hash: "futures_balances".into(),
            balance_key_prefix: "balance:".into(),
            duplicate_signal_lock_sec: 7 * 24 * 60 * 60,
            queue_name: "trade_queue".into(),
            ws_api_url: PRODUCTION_BINANCE_WS_API_URL.into(),
            rest_base_url: PRODUCTION_BINANCE_REST_API_URL.into(),
            recv_window_ms: 5_000,
            order_timeout_ms: 3_000,
            trade_allocation_bps: 3_000,
            tp_bps: 30,
            sl_bps: 30,
            excluded_base_symbols: vec!["BTC".into()],
            bridge_port: 5005,
            ticker_update_interval_ms: 100,
            balance_update_interval_ms: 500,
            max_ticker_age_ms: 2_000,
            fill_poll_attempts: 10,
            fill_poll_interval_ms: 150,
        };
        assert_eq!(cfg.balance_key("alice"), "balance:alice");
    }
}
