"""Generate fake-but-dirty raw data in the same layout, to test the pipeline offline.
Deliberate dirt: duplicate trade ids, a price spike, crossed quotes, out-of-order rows."""
import numpy as np
from common import write_batch

rng = np.random.default_rng(7)
T0 = 1_766_000_000 * 10**9  # fixed start (ns)

def make(sym, start_px, n_sec=600):
    px = start_px * np.exp(np.cumsum(rng.normal(0, 2e-5, n_sec * 100)))
    # quotes ~100/s
    q_exch = T0 + np.sort(rng.integers(0, n_sec * 10**9, len(px)))
    q_recv = q_exch + rng.lognormal(np.log(15e6), 0.4, len(px)).astype(np.int64)
    spread = start_px * 1e-5 * rng.choice([1, 1, 2, 3], len(px))
    quotes = [dict(recv_ts=int(r), symbol=sym, update_id=i, bid=float(p - s / 2), bid_qty=1.0,
                   ask=float(p + s / 2), ask_qty=1.0)
              for i, (r, p, s) in enumerate(zip(q_recv, px, spread))]
    # trades ~30/s, priced near the prevailing mid
    n_t = n_sec * 30
    idx = np.sort(rng.integers(0, len(px), n_t))
    t_exch = q_exch[idx] + rng.integers(0, 5_000_000, n_t)
    t_recv = t_exch + rng.lognormal(np.log(15e6), 0.4, n_t).astype(np.int64)
    buyer_maker = rng.random(n_t) < 0.5
    tpx = px[idx] + np.where(buyer_maker, -1, 1) * spread[idx] / 2
    trades = [dict(recv_ts=int(r), exch_ts=int(e), symbol=sym, trade_id=i, price=float(p),
                   qty=float(abs(rng.normal(0.05, 0.05)) + 1e-4), buyer_is_maker=bool(m))
              for i, (r, e, p, m) in enumerate(zip(t_recv, t_exch, tpx, buyer_maker))]
    # --- inject dirt ---
    trades += trades[100:150]                                  # duplicates
    trades[500]["price"] *= 1.5                                # bad tick (+50%)
    trades[900]["qty"] = 0.0                                   # zero qty
    for k in (300, 301, 302):                                  # crossed book
        quotes[k]["bid"], quotes[k]["ask"] = quotes[k]["ask"], quotes[k]["bid"]
    rng.shuffle(trades[2000:2100])                             # out of order
    return trades, quotes

for sym, p0 in [("BTCUSDT", 90_000.0), ("ETHUSDT", 3_500.0)]:
    t, q = make(sym, p0)
    print(sym, write_batch("trades", t), "trades,", write_batch("quotes", q), "quotes")
