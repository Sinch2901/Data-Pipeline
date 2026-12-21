"""Raw -> clean -> aligned. Uses Polars lazy API; prints a data-quality report."""
from pathlib import Path
import polars as pl

RAW, OUT = Path("data/raw"), Path("data/clean")
NS = pl.Datetime("ns")


def scan(kind):
    return pl.scan_parquet(str(RAW / kind / "**/*.parquet"), hive_partitioning=True)


def clean_trades(lf: pl.LazyFrame) -> pl.LazyFrame:
    return (
        lf.filter((pl.col("price") > 0) & (pl.col("qty") > 0))
        .unique(subset=["symbol", "trade_id"], keep="first", maintain_order=True)
        .sort(["symbol", "exch_ts"])
        # bad ticks: price >2% away from centred rolling median of 101 trades
        .with_columns(med=pl.col("price").rolling_median(101, center=True, min_samples=1).over("symbol")
                      .fill_null(pl.col("price")))
        .filter((pl.col("price") / pl.col("med") - 1).abs() < 0.02)
        .with_columns(
            exch_time=pl.col("exch_ts").cast(NS), recv_time=pl.col("recv_ts").cast(NS),
            latency_ms=(pl.col("recv_ts") - pl.col("exch_ts")) / 1e6,
        )
        .drop("med")
    )


def clean_quotes(lf: pl.LazyFrame) -> pl.LazyFrame:
    return (
        lf.filter((pl.col("bid") > 0) & (pl.col("ask") > 0) & (pl.col("bid") < pl.col("ask")))  # drop crossed
        .sort(["symbol", "recv_ts"])
        # drop consecutive no-change updates
        .filter(pl.any_horizontal(
            pl.col(c) != pl.col(c).shift(1).over("symbol")
            for c in ["bid", "ask", "bid_qty", "ask_qty"]
        ).fill_null(True))
        .with_columns(
            mid=(pl.col("bid") + pl.col("ask")) / 2,
            spread_bps=(pl.col("ask") - pl.col("bid")) / ((pl.col("ask") + pl.col("bid")) / 2) * 1e4,
            quote_ts=pl.col("recv_ts"),
        )
    )


def align(trades: pl.LazyFrame, quotes: pl.LazyFrame) -> pl.LazyFrame:
    """As-of join: each trade gets the last quote that ARRIVED before it arrived.
    Both use recv_ts (same clock, same pipe) so we never mix exchange and local clocks."""
    j = (
        trades.sort("recv_ts")
        .join_asof(quotes.sort("recv_ts").select("symbol", "quote_ts", "bid", "ask", "mid", "spread_bps", "recv_ts"),
                   on="recv_ts", by="symbol", strategy="backward", tolerance=5_000_000_000)
    )
    return j.with_columns(
        quote_age_ms=(pl.col("recv_ts") - pl.col("quote_ts")) / 1e6,
        side_exch=pl.when(pl.col("buyer_is_maker")).then(-1).otherwise(1),  # exchange's own aggressor flag
        side_quote=pl.when(pl.col("price") > pl.col("mid")).then(1)
                     .when(pl.col("price") < pl.col("mid")).then(-1).otherwise(0),  # Lee-Ready quote test
        # signed distance from mid in bps (effective half-spread when positive for buys)
        slippage_bps=(pl.col("price") / pl.col("mid") - 1) * 1e4,
    )


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    raw_t, raw_q = scan("trades"), scan("quotes")
    n_raw_t, n_raw_q = raw_t.select(pl.len()).collect().item(), raw_q.select(pl.len()).collect().item()

    ct, cq = clean_trades(raw_t), clean_quotes(raw_q)
    aligned = align(ct, cq).collect()
    cq.collect().write_parquet(OUT / "quotes_clean.parquet")
    aligned.write_parquet(OUT / "trades_aligned.parquet")

    print("=== DATA QUALITY REPORT ===")
    n_t = ct.select(pl.len()).collect().item()
    n_q = cq.select(pl.len()).collect().item()
    print(f"trades: {n_raw_t:,} raw -> {n_t:,} clean  (dropped {n_raw_t - n_t:,})")
    print(f"quotes: {n_raw_q:,} raw -> {n_q:,} clean  (dropped {n_raw_q - n_q:,})")
    print("\nlatency_ms (recv - exch) percentiles:")
    print(aligned.select(pl.col("latency_ms").quantile(q).alias(f"p{int(q*100)}") for q in (0.5, 0.9, 0.99)))
    ok = aligned.filter(pl.col("side_quote") != 0)
    print(f"\nside agreement (quote test vs exchange flag): "
          f"{(ok['side_quote'] == ok['side_exch']).mean():.1%}  on {ok.height:,} trades")
    print(f"trades with no quote in last 5s: {aligned['mid'].null_count():,}")
    gaps = (aligned.sort("symbol", "exch_ts")
            .with_columns(gap_s=(pl.col("exch_ts").diff().over("symbol")) / 1e9)
            .group_by("symbol").agg(max_gap_s=pl.col("gap_s").max(), median_age_ms=pl.col("quote_age_ms").median()))
    print("\nper-symbol max inter-trade gap / median quote age:"); print(gaps)
