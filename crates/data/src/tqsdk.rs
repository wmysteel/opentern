//! TianQin (天勤, Shinnytech): China's futures exchanges through
//! `tqsdk-rs`, with the user's own TianQin account (a free one is enough).
//!
//! Symbols are `TQ:` and TianQin's own code: `TQ:SHFE.rb2505` (a contract),
//! `TQ:KQ.m@SHFE.rb` (the main contract, rolled by TianQin) and
//! `TQ:KQ.i@SHFE.rb` (TianQin's weighted index of the product). `code` puts
//! a typed or saved code in TianQin's case (search uppercases what's typed).
//!
//! `tqsdk-rs` connects on its own (its own HTTP and websocket, not
//! `opentern_core::net`), so it can't use a proxy set in Settings: with one
//! set, the hub offers no TianQin prices and says why.
//!
//! A free account can't download history (TianQin closes the connection on
//! `load_klines`), only keep windows of the latest bars, at most `WIDTH`
//! each: that's all the history a chart gets. One thread (`serve`) owns the
//! connection (TianQin limits them per account) and every window, one per
//! symbol and interval, kept open for its live bars. Every interval up to a
//! day comes from TianQin as it is (it builds bars of any length, night
//! sessions in the next trading day's daily bar); weeks and months are
//! built from the days. A symbol's open interest is a ticker of its own,
//! TradingView's way and like the perpetuals' (`opentern_data::oi`): its id
//! and `_OI` (`TQ:SHFE.rb2705_OI`), from the same window's klines.

use crate::provider::{self, Error, KEY_REFUSED, Live, Provider, Result};
use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, TryRecvError};
use opentern_core::{AssetKind, Bar, Symbol, Timeframe};
use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};
use tqsdk_rs::{
    Access, AuthSource, ConnectOptions, InstrumentInfo, Kline, LiveRef, Quote, Readiness, SecretString, SeriesRef,
    Tick, TqApi,
};

/// The exchange prefix of TianQin's symbols.
pub const EXCHANGE: &str = "TQ";

/// What a chart says while a proxy is set (`tqsdk-rs` can't use one).
pub const NO_PROXY: &str = "TianQin can't use a proxy. Clear the proxy in Settings → General to see TianQin prices.";

/// What a chart says without a TianQin account.
pub const NO_ACCOUNT: &str = "Add your TianQin account in Settings → Data providers to see TianQin prices.";

/// What a chart says for a symbol the account may not see.
pub const NO_ACCESS: &str = "Your TianQin account has no access to this symbol.";

const CONNECT: Duration = Duration::from_secs(20);
/// Waiting for a window's bars.
const LOAD: Duration = Duration::from_secs(60);
/// The most bars a window holds (`tqsdk-rs`'s own limit).
const WIDTH: usize = 10_000;
/// How long the connection's thread waits for news before looking for asks.
const TICK: Duration = Duration::from_millis(200);
/// Waiting for a symbol's first quote.
const QUOTE: Duration = Duration::from_secs(5);
/// Fetching search's list: every contract's details.
const LIST: Duration = Duration::from_secs(120);
/// The ticks a depth stream's window holds: more than ever come between
/// two looks.
const DEPTH_WIDTH: usize = 50;

/// One of TianQin's snapshots of a contract (every 500 ms or so; it has no
/// trade-by-trade feed), for the Order flow panel.
#[derive(Clone, Debug, PartialEq)]
pub struct Depth {
    /// Exchange time, ms.
    pub time: i64,
    pub last: f64,
    /// Traded in the trading day so far.
    pub volume: f64,
    /// Best first: (price, amount). Five levels on SHFE and INE, one
    /// elsewhere.
    pub bids: Vec<(f64, f64)>,
    pub asks: Vec<(f64, f64)>,
}

/// A window's last two bars: the one that just closed, the forming one.
type Update = (Option<Bar>, Bar);
/// Where a window's bars go.
type Reply = Sender<Result<Vec<Bar>>>;
/// Where a quote goes: the latest price and the previous settlement.
type QuoteReply = Sender<Option<(f64, f64)>>;

/// What the connection's thread is asked for.
enum Ask {
    /// A window's bars, once TianQin has sent them.
    Bars {
        symbol: tqsdk_rs::Symbol,
        duration: Duration,
        oi: bool,
        reply: Reply,
    },
    /// A window's last two bars (the one that just closed, the forming one)
    /// at every update, until the receiver goes.
    Watch {
        symbol: tqsdk_rs::Symbol,
        duration: Duration,
        oi: bool,
        tx: Sender<Update>,
    },
    /// TianQin's details of a symbol.
    Info {
        symbol: tqsdk_rs::Symbol,
        reply: Sender<Option<InstrumentInfo>>,
    },
    /// A symbol's latest price and previous settlement, once TianQin has
    /// sent them (`QUOTE` at most).
    Quote {
        symbol: tqsdk_rs::Symbol,
        reply: QuoteReply,
    },
    /// The details of every live contract, main contract and index.
    List { reply: Sender<Result<Vec<InstrumentInfo>>> },
    /// A symbol's latest snapshot, then every new one, until the receiver
    /// goes.
    Depth {
        symbol: tqsdk_rs::Symbol,
        tx: Sender<Depth>,
    },
}

/// The connection's thread, with the account it logged in with.
static WORKER: Mutex<Option<(String, String, Sender<Ask>)>> = Mutex::new(None);

pub struct Tq {
    user: String,
    password: String,
}

impl Tq {
    pub fn new(user: &str, password: &str) -> Tq {
        Tq {
            user: user.into(),
            password: password.into(),
        }
    }

    /// The connection's thread for this account, logging in (again) when
    /// there's none, it ended, or the account changed.
    /// None while a proxy is set: `tqsdk-rs` would go around it.
    fn worker(&self, fresh: bool) -> Result<Sender<Ask>> {
        if opentern_core::net::typed().is_some() {
            return Err(Error::Bad(NO_PROXY.into()));
        }
        let mut worker = WORKER.lock().unwrap_or_else(|e| e.into_inner());
        if !fresh
            && let Some((u, p, tx)) = worker.as_ref()
            && *u == self.user
            && *p == self.password
        {
            return Ok(tx.clone());
        }
        let tx = start(&self.user, &self.password)?;
        *worker = Some((self.user.clone(), self.password.clone(), tx.clone()));
        Ok(tx)
    }

    /// Hands `ask` to the connection's thread (a new one if it ended).
    fn ask(&self, ask: Ask) -> Result<()> {
        match self.worker(false)?.send(ask) {
            Ok(()) => Ok(()),
            Err(e) => self.worker(true)?.send(e.0).map_err(|_| Error::Offline),
        }
    }

    /// Logs in once: Settings' key check.
    pub fn check(&self) -> Result<()> {
        self.worker(false).map(drop)
    }

    /// The symbol for a typed code, with TianQin's name and price step;
    /// None when TianQin doesn't know it.
    pub fn lookup(&self, typed: &str) -> Option<Symbol> {
        let code = code(typed)?;
        let (reply, info) = crossbeam_channel::bounded(1);
        let symbol = tqsdk_rs::Symbol::new(code.clone()).ok()?;
        self.ask(Ask::Info { symbol, reply }).ok()?;
        Some(symbol_of(info.recv_timeout(CONNECT).ok()??))
    }

    /// Every live contract, main contract (`KQ.m@`) and index (`KQ.i@`) of
    /// China's futures exchanges: search's list.
    pub fn symbols(&self) -> Result<Vec<Symbol>> {
        let (reply, list) = crossbeam_channel::bounded(1);
        self.ask(Ask::List { reply })?;
        let list = list.recv_timeout(LIST).map_err(|_| Error::Offline)??;
        opentern_core::set_contract_roles(roles(&list));
        opentern_core::set_point_values(multipliers(&list));
        Ok(list
            .into_iter()
            .filter(|i| code(i.instrument_id.as_str()).is_some())
            .map(symbol_of)
            .collect())
    }

    /// The symbol's latest snapshot, then every new one: the stream ends
    /// when the connection does.
    pub fn depth(&self, sym: &Symbol) -> Result<Receiver<Depth>> {
        let (tx, rx) = crossbeam_channel::unbounded();
        self.ask(Ask::Depth {
            symbol: symbol(sym)?,
            tx,
        })?;
        Ok(rx)
    }

    /// The latest price and the previous settlement, which China's futures
    /// count a day's change from (the previous close when there's none).
    pub fn quote(&self, sym: &Symbol) -> Option<(f64, f64)> {
        let (reply, quote) = crossbeam_channel::bounded(1);
        self.ask(Ask::Quote {
            symbol: symbol(sym).ok()?,
            reply,
        })
        .ok()?;
        quote.recv_timeout(QUOTE + Duration::from_secs(1)).ok()?
    }

    /// Every bar of the symbol's window, oldest first.
    fn bars(&self, sym: &Symbol, tf: Timeframe) -> Result<Vec<Bar>> {
        let (reply, bars) = crossbeam_channel::bounded(1);
        self.ask(Ask::Bars {
            symbol: symbol(sym)?,
            duration: duration(tf)?,
            oi: is_oi(sym),
            reply,
        })?;
        let bars = bars.recv_timeout(LOAD).map_err(|_| Error::Offline)??;
        provider::mark_ok();
        Ok(bars)
    }
}

impl Provider for Tq {
    fn natives(&self) -> Vec<Timeframe> {
        [
            "5s", "15s", "30s", "1m", "3m", "5m", "15m", "30m", "45m", "1h", "2h", "3h", "4h", "1D", "1W",
        ]
        .iter()
        .filter_map(|s| Timeframe::parse(s))
        .collect()
    }

    fn latest(&self, sym: &Symbol, tf: Timeframe, n: usize) -> Result<Vec<Bar>> {
        let mut bars = self.bars(sym, tf)?;
        bars.drain(..bars.len().saturating_sub(n));
        Ok(bars)
    }

    fn since(&self, sym: &Symbol, tf: Timeframe, start: i64) -> Result<Vec<Bar>> {
        let mut bars = self.bars(sym, tf)?;
        bars.retain(|b| b.time >= start);
        Ok(bars)
    }

    fn before(&self, sym: &Symbol, tf: Timeframe, end: i64, n: usize) -> Result<Vec<Bar>> {
        // Nothing before the window's first bar: the history ends there.
        let mut bars = self.bars(sym, tf)?;
        bars.retain(|b| b.time < end);
        bars.drain(..bars.len().saturating_sub(n));
        Ok(bars)
    }

    fn stream(&self, sym: &Symbol, tf: Timeframe, sink: &mut dyn FnMut(Live) -> bool) -> Result<()> {
        let (tx, rx) = crossbeam_channel::unbounded();
        self.ask(Ask::Watch {
            symbol: symbol(sym)?,
            duration: duration(tf)?,
            oi: is_oi(sym),
            tx,
        })?;
        let mut last = i64::MIN;
        loop {
            let live = match rx.recv_timeout(Duration::from_secs(1)) {
                Ok((closed, forming)) => {
                    provider::mark_ok();
                    // A new bar: first the one that just closed, in full.
                    if forming.time > last
                        && last != i64::MIN
                        && let Some(c) = closed
                        && !sink(Live::Bar(c))
                    {
                        return Ok(());
                    }
                    last = forming.time;
                    Live::Bar(forming)
                }
                Err(RecvTimeoutError::Timeout) => Live::Idle,
                Err(RecvTimeoutError::Disconnected) => return Err(Error::Offline),
            };
            if !sink(live) {
                return Ok(());
            }
        }
    }
}

/// Logs in on a new thread that then serves asks; waits for the login.
fn start(user: &str, password: &str) -> Result<Sender<Ask>> {
    let access = Access::UserPassword {
        user: user.into(),
        password: SecretString::new(password.to_string()),
    };
    let mut options = ConnectOptions::new(AuthSource::Login(access));
    options.connect_timeout = CONNECT;
    let (tx, asks) = crossbeam_channel::unbounded();
    let (done, login) = crossbeam_channel::bounded(1);
    std::thread::Builder::new()
        .name("tqsdk".into())
        .spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread().enable_all().build() else {
                let _ = done.send(Err(Error::Down("TianQin couldn't start.".into())));
                return;
            };
            rt.block_on(async move {
                let api = match tokio::time::timeout(CONNECT, TqApi::connect(options, Vec::new())).await {
                    Ok(Ok(api)) => api,
                    Ok(Err(e)) => {
                        let _ = done.send(Err(error(e)));
                        return;
                    }
                    Err(_) => {
                        let _ = done.send(Err(Error::Offline));
                        return;
                    }
                };
                let _ = done.send(Ok(()));
                serve(api, asks).await;
            });
        })
        .map_err(|_| Error::Down("TianQin couldn't start.".into()))?;
    login
        .recv_timeout(CONNECT + Duration::from_secs(5))
        .map_err(|_| Error::Offline)??;
    provider::mark_ok();
    Ok(tx)
}

/// The connection's loop: takes asks, answers windows once TianQin has
/// sent them, and passes on every live update. Ends when the connection
/// fails (callers then see their channels close) or nobody can ask anymore.
async fn serve(mut api: TqApi, asks: Receiver<Ask>) {
    let mut windows: HashMap<(String, Duration), SeriesRef<Kline>> = HashMap::new();
    let mut waiting: Vec<(SeriesRef<Kline>, bool, Reply)> = Vec::new();
    let mut watches: Vec<(SeriesRef<Kline>, bool, Sender<Update>)> = Vec::new();
    let mut quotes: HashMap<String, LiveRef<Quote>> = HashMap::new();
    let mut quoting: Vec<(LiveRef<Quote>, QuoteReply, Instant)> = Vec::new();
    // Each depth stream's window and the time of the last tick it passed on.
    let mut depths: Vec<(SeriesRef<Tick>, i64, Sender<Depth>)> = Vec::new();
    loop {
        loop {
            match asks.try_recv() {
                Ok(Ask::Bars {
                    symbol,
                    duration,
                    oi,
                    reply,
                }) => match window(&mut api, &mut windows, symbol, duration) {
                    Ok(w) => waiting.push((w, oi, reply)),
                    Err(e) => {
                        let _ = reply.send(Err(error(e)));
                    }
                },
                Ok(Ask::Watch {
                    symbol,
                    duration,
                    oi,
                    tx,
                }) => {
                    // A window that can't open drops `tx`: the stream ends.
                    if let Ok(w) = window(&mut api, &mut windows, symbol, duration) {
                        watches.push((w, oi, tx));
                    }
                }
                Ok(Ask::Info { symbol, reply }) => {
                    let info = infos(&mut api, &[symbol], CONNECT).await.ok();
                    let _ = reply.send(info.and_then(|v| v.into_iter().next()));
                }
                Ok(Ask::Quote { symbol, reply }) => {
                    let key = symbol.as_str().to_string();
                    let quote = match quotes.get(&key) {
                        Some(q) => Ok(q.clone()),
                        None => api.get_quote(symbol),
                    };
                    match quote {
                        Ok(q) => {
                            quotes.insert(key, q.clone());
                            quoting.push((q, reply, Instant::now()));
                        }
                        Err(_) => {
                            let _ = reply.send(None);
                        }
                    }
                }
                Ok(Ask::List { reply }) => {
                    let _ = reply.send(list(&mut api).await);
                }
                Ok(Ask::Depth { symbol, tx }) => {
                    // A window that can't open drops `tx`: the stream ends.
                    if let Ok(w) = api.get_tick_serial(symbol, DEPTH_WIDTH) {
                        depths.push((w, i64::MIN, tx));
                    }
                }
                Err(TryRecvError::Empty) => break,
                Err(TryRecvError::Disconnected) => {
                    let _ = api.close().await;
                    return;
                }
            }
        }
        waiting.retain(|(w, oi, reply)| match api.component().series_readiness(w) {
            Ok(Readiness::Pending) => true,
            Ok(Readiness::Ready) => {
                let _ = reply.send(Ok(rows(w, *oi)));
                false
            }
            Err(e) => {
                let _ = reply.send(Err(error(e)));
                false
            }
        });
        quoting.retain(|(q, reply, at)| match price(q) {
            Some(p) => {
                let _ = reply.send(Some(p));
                false
            }
            None if at.elapsed() >= QUOTE => {
                let _ = reply.send(None);
                false
            }
            None => true,
        });
        let Ok(pulse) = api.wait_update(Some(Instant::now() + TICK)).await else {
            return;
        };
        // A stream that ended is dropped at its window's next update.
        watches.retain(
            |(w, oi, tx)| match pulse.series_change(w).and_then(|_| last_two(w, *oi)) {
                Some(update) => tx.send(update).is_ok(),
                None => true,
            },
        );
        depths.retain_mut(|(w, last, tx)| {
            if pulse.series_change(w).is_none() {
                return true;
            }
            let new = fresh(w, last);
            new.into_iter().all(|d| tx.send(d).is_ok())
        });
    }
}

/// The window's ticks after `last` (on the first look only the newest:
/// the others came before the stream began), and `last` moved to it.
fn fresh(w: &SeriesRef<Tick>, last: &mut i64) -> Vec<Depth> {
    let ticks: Vec<Tick> = w
        .with_columns(|v| (0..v.len()).filter_map(|i| v.row(i)).collect())
        .unwrap_or_default();
    let Some(newest) = ticks.last().map(|t| t.datetime_ns) else {
        return Vec::new();
    };
    let first = *last == i64::MIN;
    let after = *last;
    *last = (*last).max(newest);
    if first {
        return vec![depth(&ticks[ticks.len() - 1])];
    }
    ticks.iter().filter(|t| t.datetime_ns > after).map(depth).collect()
}

fn depth(t: &Tick) -> Depth {
    let side = |levels: [(f64, i64); 5]| -> Vec<(f64, f64)> {
        levels
            .into_iter()
            .take_while(|(p, q)| p.is_finite() && *p > 0.0 && *q > 0)
            .map(|(p, q)| (p, q as f64))
            .collect()
    };
    Depth {
        time: t.datetime_ns / 1_000_000,
        last: t.last_price,
        volume: t.volume as f64,
        bids: side([
            (t.bid_price1, t.bid_volume1),
            (t.bid_price2, t.bid_volume2),
            (t.bid_price3, t.bid_volume3),
            (t.bid_price4, t.bid_volume4),
            (t.bid_price5, t.bid_volume5),
        ]),
        asks: side([
            (t.ask_price1, t.ask_volume1),
            (t.ask_price2, t.ask_volume2),
            (t.ask_price3, t.ask_volume3),
            (t.ask_price4, t.ask_volume4),
            (t.ask_price5, t.ask_volume5),
        ]),
    }
}

/// TianQin's details of `symbols`. Their names land in the quotes one
/// update after they're answered (they came back empty): asked again then.
async fn infos(
    api: &mut TqApi,
    symbols: &[tqsdk_rs::Symbol],
    limit: Duration,
) -> tqsdk_rs::Result<Vec<InstrumentInfo>> {
    tokio::time::timeout(limit, api.query_symbol_info(symbols))
        .await
        .map_err(|_| tqsdk_rs::Error::Timeout("query_symbol_info".into()))??;
    let _ = api.wait_update(Some(Instant::now() + TICK)).await;
    api.query_symbol_info(symbols).await
}

/// Every live futures contract, main contract and index, with details
/// (the caller keeps China's futures exchanges' only: stock indices too
/// are of class INDEX, and main contracts and indices have the exchange
/// `KQ`, so no exchange filter here).
async fn list(api: &mut TqApi) -> Result<Vec<InstrumentInfo>> {
    use tqsdk_rs::InstrumentClass as C;
    let filter = tqsdk_rs::component::SymbolFilter {
        ins_class: Some(vec![C::Future, C::Cont, C::Index]),
        expired: Some(false),
        ..Default::default()
    };
    let symbols = tokio::time::timeout(LIST, api.query_quotes(filter))
        .await
        .map_err(|_| Error::Offline)?
        .map_err(error)?;
    let symbols: Vec<_> = symbols.into_iter().filter(|s| code(s.as_str()).is_some()).collect();
    infos(api, &symbols, LIST).await.map_err(error)
}

/// Each product's main contract (what its `KQ.m@` follows) and next
/// contract (the most open interest at the last settlement after the main).
fn roles(list: &[InstrumentInfo]) -> HashMap<String, opentern_core::ContractRole> {
    use opentern_core::ContractRole;
    use tqsdk_rs::InstrumentClass as C;
    let id = |s: &tqsdk_rs::Symbol| format!("{EXCHANGE}:{}", s.as_str());
    let mut out: HashMap<String, ContractRole> = list
        .iter()
        .filter(|i| i.ins_class == C::Cont)
        .filter_map(|i| i.underlying_symbol.as_ref())
        .map(|s| (id(s), ContractRole::Main))
        .collect();
    let mut next: HashMap<String, (f64, String)> = HashMap::new();
    for i in list.iter().filter(|i| i.ins_class == C::Future) {
        let (key, oi) = (id(&i.instrument_id), i.pre_open_interest.unwrap_or(0.0));
        let Some(product) = opentern_core::calendar::china_product(i.instrument_id.as_str()) else {
            continue;
        };
        if oi > 0.0 && !out.contains_key(&key) && next.get(&product).is_none_or(|(best, _)| oi > *best) {
            next.insert(product, (oi, key));
        }
    }
    out.extend(next.into_values().map(|(_, key)| (key, ContractRole::Next)));
    out
}

/// Each product's multiplier (`SHFE.rb` → 10 tonnes a lot), from its
/// contracts: strategies count a point of price as worth this.
fn multipliers(list: &[InstrumentInfo]) -> HashMap<String, f64> {
    list.iter()
        .filter(|i| i.ins_class == tqsdk_rs::InstrumentClass::Future)
        .filter_map(|i| {
            let m = i.volume_multiple.filter(|m| *m > 0.0)?;
            Some((opentern_core::calendar::china_product(i.instrument_id.as_str())?, m))
        })
        .collect()
}

/// A quote's latest price and previous settlement, once both are in.
fn price(q: &LiveRef<Quote>) -> Option<(f64, f64)> {
    q.with(|q| {
        let ok = |v: Option<f64>| v.filter(|v| v.is_finite() && *v > 0.0);
        Some((ok(q.last_price)?, ok(q.pre_settlement).or(ok(q.pre_close))?))
    })
}

/// A symbol from TianQin's details: its name (螺纹钢2505), price step. Its
/// product's night session goes to the calendar (`Market::ChinaFutures`).
fn symbol_of(info: InstrumentInfo) -> Symbol {
    // No day session either: the hours weren't sent, not "no night".
    if !info.trading_time_day.is_empty()
        && let Some(product) = opentern_core::calendar::china_product(info.instrument_id.as_str())
    {
        let end = info.trading_time_night.last().and_then(|[_, end]| minutes(end));
        opentern_core::calendar::set_china_night(&product, end);
    }
    Symbol {
        id: format!("{EXCHANGE}:{}", info.instrument_id.as_str()),
        description: info.instrument_name,
        kind: AssetKind::Futures,
        currency: "CNY".into(),
        tick_size: info.price_tick.filter(|t| *t > 0.0).unwrap_or(1.0),
        min_qty: 1.0,
        timezone: "Asia/Shanghai".into(),
    }
}

/// "25:00:00" → 1500: TianQin counts a night past midnight on from 24:00.
fn minutes(hms: &str) -> Option<u16> {
    let mut parts = hms.split(':');
    let h: u16 = parts.next()?.parse().ok()?;
    let m: u16 = parts.next()?.parse().ok()?;
    Some(h * 60 + m)
}

/// The symbol's window of `WIDTH` bars at `duration`, opened once.
fn window(
    api: &mut TqApi,
    windows: &mut HashMap<(String, Duration), SeriesRef<Kline>>,
    symbol: tqsdk_rs::Symbol,
    duration: Duration,
) -> tqsdk_rs::Result<SeriesRef<Kline>> {
    let key = (symbol.as_str().to_string(), duration);
    if let Some(w) = windows.get(&key) {
        return Ok(w.clone());
    }
    let w = api.get_kline_serial(symbol, duration, WIDTH)?;
    windows.insert(key, w.clone());
    Ok(w)
}

/// Whether the window's bars are days or weeks (dated, not timed).
fn daily(w: &SeriesRef<Kline>) -> bool {
    w.key().duration_ns >= 86_400_000_000_000
}

fn rows(w: &SeriesRef<Kline>, oi: bool) -> Vec<Bar> {
    let daily = daily(w);
    w.with_columns(|v| {
        (0..v.len())
            .filter_map(|i| v.row(i))
            .filter_map(|k| bar(&k, daily, oi))
            .collect()
    })
    .unwrap_or_default()
}

fn last_two(w: &SeriesRef<Kline>, oi: bool) -> Option<Update> {
    let daily = daily(w);
    w.with_columns(|v| {
        let n = v.len();
        let forming = bar(&v.row(n.checked_sub(1)?)?, daily, oi)?;
        let closed = n.checked_sub(2).and_then(|i| v.row(i)).and_then(|k| bar(&k, daily, oi));
        Some((closed, forming))
    })
    .ok()
    .flatten()
}

fn error(e: tqsdk_rs::Error) -> Error {
    use tqsdk_rs::Error as E;
    match e {
        E::Authentication(_) => Error::Bad(KEY_REFUSED.into()),
        E::PermissionDenied { .. } => Error::Bad(NO_ACCESS.into()),
        E::Connection(_) | E::Timeout(_) | E::Closed => Error::Offline,
        e => Error::Down(e.to_string()),
    }
}

/// TianQin's code for a typed or saved one, in TianQin's case: SHFE, DCE,
/// INE and GFEX products are lower case, CZCE and CFFEX upper case
/// (`SHFE.RB2505` → `SHFE.rb2505`, `kq.m@czce.sr` → `KQ.m@CZCE.SR`).
/// None for anything but a futures exchange's code.
pub fn code(typed: &str) -> Option<String> {
    let typed = typed.trim();
    let (prefix, rest) = match typed.split_once('@') {
        Some((p, r)) => match p.to_ascii_lowercase().as_str() {
            "kq.m" => ("KQ.m@", r),
            "kq.i" => ("KQ.i@", r),
            _ => return None,
        },
        None => ("", typed),
    };
    let (ex, c) = rest.split_once('.')?;
    let ex = ex.to_ascii_uppercase();
    if c.is_empty() || !c.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '-') {
        return None;
    }
    let c = match ex.as_str() {
        "SHFE" | "DCE" | "INE" | "GFEX" => {
            // The product's letters only: an option's C or P stays.
            let n = c.find(|ch: char| !ch.is_ascii_alphabetic()).unwrap_or(c.len());
            format!("{}{}", c[..n].to_ascii_lowercase(), &c[n..])
        }
        "CZCE" | "CFFEX" => c.to_ascii_uppercase(),
        _ => return None,
    };
    Some(format!("{prefix}{ex}.{c}"))
}

/// An open interest ticker (`TQ:SHFE.rb2705_OI`).
fn is_oi(sym: &Symbol) -> bool {
    sym.ticker().ends_with("_OI")
}

/// TianQin's symbol, an open interest ticker's too (its contract's).
fn symbol(sym: &Symbol) -> Result<tqsdk_rs::Symbol> {
    code(sym.ticker().trim_end_matches("_OI"))
        .and_then(|c| tqsdk_rs::Symbol::new(c).ok())
        .ok_or_else(|| Error::Bad(format!("{} isn't a TianQin symbol.", sym.ticker())))
}

fn duration(tf: Timeframe) -> Result<Duration> {
    tf.millis()
        .map(|ms| Duration::from_millis(ms as u64))
        .ok_or_else(|| Error::Bad(format!("{} bars aren't available for this symbol.", tf.label())))
}

/// A kline as a bar: its prices, or with `oi` its open interest (opening
/// at the bar's start and closing at its end, as the perpetuals' do; no
/// volume). TianQin dates a day or week at 00:00 Beijing time of its
/// trading day (Monday for a week); like every source's, it's stamped at
/// 00:00 UTC of that date.
fn bar(k: &Kline, daily: bool, oi: bool) -> Option<Bar> {
    if oi {
        let close = k.close_oi;
        let open = if k.open_oi > 0.0 { k.open_oi } else { close };
        let k = Kline {
            open,
            high: open.max(close),
            low: open.min(close),
            close,
            volume: 0,
            ..*k
        };
        return (close > 0.0 && close.is_finite())
            .then(|| bar(&k, daily, false))
            .flatten();
    }
    let ok = [k.open, k.high, k.low, k.close].iter().all(|v| v.is_finite());
    let t = k.datetime_ns / 1_000_000;
    let time = if daily {
        let tz = jiff::tz::TimeZone::get("Asia/Shanghai").unwrap_or(jiff::tz::TimeZone::UTC);
        crate::resample::to_utc_midnight(t, &tz)
    } else {
        t
    };
    (ok && k.datetime_ns > 0).then_some(Bar {
        time,
        open: k.open,
        high: k.high,
        low: k.low,
        close: k.close,
        volume: k.volume as f64,
        quote_volume: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn codes_take_tianqins_case() {
        assert_eq!(code("SHFE.RB2505").as_deref(), Some("SHFE.rb2505"));
        assert_eq!(code("dce.m2509").as_deref(), Some("DCE.m2509"));
        assert_eq!(code("czce.sr509").as_deref(), Some("CZCE.SR509"));
        assert_eq!(code("CFFEX.if2506").as_deref(), Some("CFFEX.IF2506"));
        assert_eq!(code("KQ.M@SHFE.RB").as_deref(), Some("KQ.m@SHFE.rb"));
        assert_eq!(code("kq.i@gfex.SI").as_deref(), Some("KQ.i@GFEX.si"));
        assert_eq!(code("SHFE.CU2505C70000").as_deref(), Some("SHFE.cu2505C70000"));
        assert_eq!(code("DCE.M2505-C-3000").as_deref(), Some("DCE.m2505-C-3000"));
    }

    #[test]
    fn other_codes_are_not_tianqins() {
        for s in [
            "SSE.600000",
            "RB2505",
            "KQ.x@SHFE.rb",
            "SHFE.",
            "SHFE.rb 2505",
            "SHFE.rb/hc",
        ] {
            assert_eq!(code(s), None, "{s}");
        }
    }

    #[test]
    fn bars_come_from_klines() {
        let k = Kline {
            id: 0,
            datetime_ns: 1_735_693_200_000_000_000,
            open: 3500.0,
            high: 3510.0,
            low: 3495.0,
            close: 3505.0,
            volume: 1200,
            open_oi: 0.0,
            close_oi: 0.0,
        };
        let b = bar(&k, false, false).unwrap();
        assert_eq!((b.time, b.close, b.volume), (1_735_693_200_000, 3505.0, 1200.0));
        assert!(bar(&Kline { open: f64::NAN, ..k }, false, false).is_none());
        // Its open interest: from the start to the end, no volume; none
        // where TianQin has none (0).
        assert!(bar(&k, false, true).is_none());
        let held = Kline {
            open_oi: 1_800_000.0,
            close_oi: 1_790_000.0,
            ..k
        };
        let oi = bar(&held, false, true).unwrap();
        assert_eq!(
            (oi.open, oi.high, oi.low, oi.close, oi.volume),
            (1_800_000.0, 1_800_000.0, 1_790_000.0, 1_790_000.0, 0.0)
        );
        assert!(is_oi(&Symbol::bare("TQ:KQ.m@SHFE.rb_OI")));
        assert_eq!(
            symbol(&Symbol::bare("TQ:KQ.m@SHFE.rb_OI")).unwrap().as_str(),
            "KQ.m@SHFE.rb"
        );
        // 11 Dec 2026's daily bar, 00:00 Beijing time: 11 Dec at 00:00 UTC.
        let day = Kline {
            datetime_ns: 1_796_918_400_000_000_000,
            ..k
        };
        assert_eq!(bar(&day, true, false).unwrap().time, 1_796_947_200_000);
    }

    /// A real account (`TQ_AUTH_USER`, `TQ_AUTH_PASS`): lookup, the latest
    /// bars at three intervals and up to 30 s of live bars (none outside
    /// trading hours).
    #[test]
    #[ignore]
    fn a_real_account() {
        let (Ok(user), Ok(password)) = (std::env::var("TQ_AUTH_USER"), std::env::var("TQ_AUTH_PASS")) else {
            return;
        };
        let tq = Tq::new(&user, &password);
        let sym = tq.lookup("kq.m@shfe.rb").expect("lookup");
        println!("{} {} tick {}", sym.id, sym.description, sym.tick_size);
        let at = Instant::now();
        let list = tq.symbols().expect("list");
        let named = |id: &str| list.iter().find(|s| s.id == id).map(|s| s.description.clone());
        println!(
            "list: {} symbols in {:?}; {:?} {:?} {:?}",
            list.len(),
            at.elapsed(),
            named("TQ:KQ.m@SHFE.rb"),
            named("TQ:KQ.i@SHFE.rb"),
            list.iter()
                .find(|s| s.id.starts_with("TQ:CZCE."))
                .map(|s| (&s.id, &s.description))
        );
        assert!(named("TQ:KQ.m@SHFE.rb").is_some_and(|n| !n.is_empty()));
        for id in [
            "TQ:KQ.m@SHFE.rb",
            "TQ:KQ.m@SHFE.au",
            "TQ:KQ.m@CZCE.SR",
            "TQ:KQ.m@CFFEX.IF",
        ] {
            let product = opentern_core::calendar::china_product(id).unwrap();
            let roles: Vec<_> = list
                .iter()
                .filter(|s| opentern_core::calendar::china_product(s.ticker()).as_deref() == Some(product.as_str()))
                .filter_map(|s| Some((s.id.clone(), opentern_core::contract_role(&s.id)?)))
                .collect();
            println!("roles {product}: {roles:?}");
        }
        for id in [
            "TQ:SHFE.rb2705",
            "TQ:KQ.m@SHFE.au",
            "TQ:CFFEX.IF2612",
            "TQ:KQ.m@SHFE.rb_OI",
        ] {
            println!("point value {id}: {}", opentern_core::point_value(id));
        }
        // Each product's night session, as TianQin gave it.
        for id in [
            "TQ:KQ.m@SHFE.au",
            "TQ:KQ.m@SHFE.rb",
            "TQ:KQ.m@CZCE.AP",
            "TQ:KQ.m@SHFE.cu",
        ] {
            println!(
                "hours {id}: {:?}",
                opentern_core::calendar::Market::of(&Symbol::bare(id))
            );
        }
        println!("quote: {:?}", tq.quote(&sym).expect("quote"));
        // The Order flow panel's snapshots: SHFE's five levels, DCE's one.
        for (id, levels) in [("TQ:KQ.m@SHFE.rb", 5), ("TQ:KQ.m@DCE.m", 1)] {
            let rx = tq.depth(&Symbol::bare(id)).expect("depth");
            let d = rx.recv_timeout(Duration::from_secs(30)).expect("a snapshot");
            println!("depth {id}: {d:?}, then {} in 3 s", {
                std::thread::sleep(Duration::from_secs(3));
                rx.try_iter().count()
            });
            assert_eq!((d.bids.len(), d.asks.len()), (levels, levels));
        }
        for tf in ["1m", "1h", "1D", "1W"] {
            let tf = Timeframe::parse(tf).unwrap();
            let bars = tq.latest(&sym, tf, WIDTH).expect("latest");
            let (first, last) = (bars.first().expect("bars"), bars.last().expect("bars"));
            println!(
                "{}: {} bars, {} to {} (last close {})",
                tf.label(),
                bars.len(),
                first.time,
                last.time,
                last.close
            );
            assert!(tq.before(&sym, tf, first.time, 500).expect("before").is_empty());
        }
        // Its open interest ticker, from the same klines.
        let oi = Symbol::bare(&format!("{}_OI", sym.id));
        let held = tq
            .latest(&oi, Timeframe::parse("1D").unwrap(), 3)
            .expect("open interest");
        println!(
            "open interest: {:?}",
            held.iter().map(|b| (b.time, b.open, b.close)).collect::<Vec<_>>()
        );
        let until = Instant::now() + Duration::from_secs(30);
        tq.stream(&sym, Timeframe::parse("1m").unwrap(), &mut |l| {
            if let Live::Bar(b) = l {
                println!("live {} {}", b.time, b.close);
            }
            Instant::now() < until
        })
        .expect("stream");
    }
}
