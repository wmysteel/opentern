//! China's futures through TianQin, which sends a snapshot of each contract
//! every 500 ms or so, not each trade. The book is the snapshot's levels
//! (five on SHFE and INE, one elsewhere). What traded between two
//! snapshots is the volume's rise, at the last price; its aggressor is
//! where that price stands against the previous snapshot: at or above the
//! best ask a buyer, at or below the best bid a seller, between them
//! neither. Measured on a night of ticks (Dec 2026): 89–100% of the volume
//! gets a side. Two trades either way inside one snapshot count as one.

use super::{Shared, Side, State, Status, Trade, Unsupported, Wake};
use crate::provider::{self, Error, KEY_REFUSED};
use crate::tqsdk::{Depth, NO_ACCESS, NO_PROXY};
use crossbeam_channel::{Receiver, RecvTimeoutError};
use opentern_core::Symbol;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

/// What traded between two snapshots: (price, amount, aggressor).
pub(crate) fn traded(prev: &Depth, now: &Depth) -> Option<(f64, f64, Option<Side>)> {
    let qty = now.volume - prev.volume;
    // Nothing traded, or a new trading day (the volume starts again).
    if !(qty > 0.0 && now.last.is_finite()) {
        return None;
    }
    let side = match (prev.bids.first(), prev.asks.first()) {
        (_, Some((ask, _))) if now.last >= *ask => Some(Side::Buy),
        (Some((bid, _)), _) if now.last <= *bid => Some(Side::Sell),
        _ => None,
    };
    Some((now.last, qty, side))
}

/// Keeps the contract's book until `shared` is stopped; a dropped
/// connection is tried again.
pub(super) fn run(sym: &Symbol, st: &mut State, shared: &Shared, wake: &Wake) {
    // An index (`KQ.i@`) has no book, open interest neither.
    if sym.ticker().starts_with("KQ.i@") || sym.ticker().ends_with("_OI") {
        return said(st, shared, wake, Unsupported::Market);
    }
    let Some(tq) = crate::hub::tianqin() else {
        return said(st, shared, wake, Unsupported::Said(crate::tqsdk::NO_ACCOUNT));
    };
    let mut wait = Duration::from_secs(1);
    while !shared.stop.load(Ordering::Relaxed) {
        match tq.depth(sym) {
            Ok(rx) => {
                follow(&rx, st, shared, wake);
                wait = Duration::from_secs(1);
            }
            // Nothing a retry would change.
            Err(Error::Bad(m)) => {
                let why = [NO_PROXY, NO_ACCESS, KEY_REFUSED]
                    .into_iter()
                    .find(|w| *w == m)
                    .map_or(Unsupported::Market, Unsupported::Said);
                return said(st, shared, wake, why);
            }
            Err(_) => {}
        }
        st.status = Status::Reconnecting;
        st.dirty = true;
        st.publish(shared, wake, true);
        let until = Instant::now() + wait;
        while Instant::now() < until {
            if shared.stop.load(Ordering::Relaxed) {
                return;
            }
            std::thread::sleep(Duration::from_millis(100));
        }
        wait = (wait * 2).min(Duration::from_secs(30));
    }
}

fn said(st: &mut State, shared: &Shared, wake: &Wake, why: Unsupported) {
    st.status = Status::Unsupported(why);
    st.dirty = true;
    st.publish(shared, wake, true);
}

/// Applies the stream's snapshots until it ends or `shared` is stopped.
fn follow(rx: &Receiver<Depth>, st: &mut State, shared: &Shared, wake: &Wake) {
    let mut prev: Option<Depth> = None;
    while !shared.stop.load(Ordering::Relaxed) {
        if shared.reset.swap(false, Ordering::Relaxed) {
            st.reset_traded();
        }
        match rx.recv_timeout(Duration::from_millis(100)) {
            Ok(d) => {
                match &prev {
                    // The latest snapshot when the stream began (the
                    // market may be closed): the book, nothing traded.
                    None => {
                        st.replace(&d.bids, &d.asks);
                        st.live();
                    }
                    Some(p) => {
                        // Before the book moves: `trade` checks the side
                        // against the book it was taken from.
                        if let Some((price, qty, side)) = traded(p, &d) {
                            st.trade(Trade {
                                time: provider::now_ms(),
                                price,
                                qty,
                                side,
                            });
                        }
                        st.refresh(&d.bids, &d.asks);
                        st.heard();
                    }
                }
                prev = Some(d);
            }
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return,
        }
        st.tick(provider::now_ms());
        st.publish(shared, wake, false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn depth(last: f64, volume: f64, bid: f64, ask: f64) -> Depth {
        Depth {
            time: 0,
            last,
            volume,
            bids: vec![(bid, 10.0)],
            asks: vec![(ask, 10.0)],
        }
    }

    #[test]
    fn the_aggressor_is_where_the_price_meets_the_last_book() {
        let prev = depth(3500.0, 1000.0, 3499.0, 3501.0);
        // At the ask: bought; through it too.
        assert_eq!(
            traded(&prev, &depth(3501.0, 1006.0, 3500.0, 3502.0)),
            Some((3501.0, 6.0, Some(Side::Buy)))
        );
        assert_eq!(
            traded(&prev, &depth(3503.0, 1001.0, 3502.0, 3504.0)),
            Some((3503.0, 1.0, Some(Side::Buy)))
        );
        // At the bid: sold.
        assert_eq!(
            traded(&prev, &depth(3499.0, 1004.0, 3498.0, 3499.0)),
            Some((3499.0, 4.0, Some(Side::Sell)))
        );
        // Between them: no side.
        let wide = depth(3500.0, 1000.0, 3498.0, 3502.0);
        assert_eq!(
            traded(&wide, &depth(3500.0, 1002.0, 3498.0, 3502.0)),
            Some((3500.0, 2.0, None))
        );
        // Nothing traded, or a new day's volume.
        assert_eq!(traded(&prev, &depth(3501.0, 1000.0, 3500.0, 3502.0)), None);
        assert_eq!(traded(&prev, &depth(3501.0, 12.0, 3500.0, 3502.0)), None);
        // Up at the limit: no asks, a trade at the bid still sells.
        let limit = Depth {
            asks: Vec::new(),
            ..depth(3600.0, 1000.0, 3600.0, 0.0)
        };
        assert_eq!(
            traded(&limit, &depth(3600.0, 1003.0, 3600.0, 0.0)),
            Some((3600.0, 3.0, Some(Side::Sell)))
        );
    }
}
