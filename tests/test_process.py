import sys
from pathlib import Path

import polars as pl

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
from process import clean_trades, clean_quotes, align  # noqa: E402


def trades(rows):
    cols = ["recv_ts", "exch_ts", "symbol", "trade_id", "price", "qty", "buyer_is_maker"]
    return pl.DataFrame(rows, schema=cols, orient="row").lazy()


def quotes(rows):
    cols = ["recv_ts", "symbol", "update_id", "bid", "bid_qty", "ask", "ask_qty"]
    return pl.DataFrame(rows, schema=cols, orient="row").lazy()


def test_duplicate_trades_removed():
    df = trades([
        (2_000, 1_000, "BTC", 1, 100.0, 1.0, False),
        (2_001, 1_000, "BTC", 1, 100.0, 1.0, False),  # same trade_id
        (3_000, 2_000, "BTC", 2, 100.1, 1.0, True),
    ])
    out = clean_trades(df).collect()
    assert out.height == 2


def test_invalid_price_or_qty_removed():
    df = trades([
        (2_000, 1_000, "BTC", 1, 100.0, 1.0, False),
        (3_000, 2_000, "BTC", 2, 100.0, 0.0, False),   # zero qty
        (4_000, 3_000, "BTC", 3, -5.0, 1.0, False),    # negative price
    ])
    out = clean_trades(df).collect()
    assert out["trade_id"].to_list() == [1]


def test_price_spike_removed():
    rows = [(1_000 + i, 1_000 + i, "BTC", i, 100.0, 1.0, False) for i in range(1, 30)]
    rows[10] = (rows[10][0], rows[10][1], "BTC", 11, 150.0, 1.0, False)  # +50% spike
    out = clean_trades(trades(rows)).collect()
    assert 11 not in out["trade_id"].to_list()
    assert out.height == 28


def test_crossed_quotes_removed():
    df = quotes([
        (1_000, "BTC", 1, 99.0, 1.0, 100.0, 1.0),   # normal
        (2_000, "BTC", 2, 101.0, 1.0, 100.0, 1.0),  # crossed: bid > ask
        (3_000, "BTC", 3, 99.5, 1.0, 100.5, 1.0),   # normal
    ])
    out = clean_quotes(df).collect()
    assert out["update_id"].to_list() == [1, 3]


def test_unchanged_quotes_dropped():
    df = quotes([
        (1_000, "BTC", 1, 99.0, 1.0, 100.0, 1.0),
        (2_000, "BTC", 2, 99.0, 1.0, 100.0, 1.0),  # no change
        (3_000, "BTC", 3, 99.5, 1.0, 100.0, 1.0),  # changed
    ])
    out = clean_quotes(df).collect()
    assert out["update_id"].to_list() == [1, 3]


def test_asof_join_uses_only_past_quotes():
    """A trade must be matched to the last quote that arrived BEFORE it, never a later one."""
    q = clean_quotes(quotes([
        (1_000, "BTC", 1, 99.0, 1.0, 101.0, 1.0),   # mid 100
        (5_000, "BTC", 2, 109.0, 1.0, 111.0, 1.0),  # mid 110, arrives AFTER the trade
    ]))
    t = clean_trades(trades([(3_000, 2_900, "BTC", 1, 101.0, 1.0, False)]))
    out = align(t, q).collect()
    assert out["mid"].to_list() == [100.0]
    assert out["quote_age_ms"].to_list() == [(3_000 - 1_000) / 1e6]


def test_no_quote_before_trade_gives_null():
    q = clean_quotes(quotes([(5_000, "BTC", 1, 99.0, 1.0, 101.0, 1.0)]))
    t = clean_trades(trades([(3_000, 2_900, "BTC", 1, 100.0, 1.0, False)]))
    out = align(t, q).collect()
    assert out["mid"][0] is None


def test_trade_side_from_exchange_flag():
    q = clean_quotes(quotes([(1_000, "BTC", 1, 99.0, 1.0, 101.0, 1.0)]))
    t = clean_trades(trades([
        (3_000, 2_900, "BTC", 1, 101.0, 1.0, False),  # buyer aggressor
        (4_000, 3_900, "BTC", 2, 99.0, 1.0, True),    # seller aggressor
    ]))
    out = align(t, q).sort("trade_id").collect()
    assert out["side_exch"].to_list() == [1, -1]
    assert out["side_quote"].to_list() == [1, -1]
