"""DuckDB queries straight on the Parquet files (no loading step)."""
import duckdb

con = duckdb.connect()
for kind in ("trades", "quotes"):
    con.sql(f"CREATE VIEW {kind} AS SELECT * FROM read_parquet('data/raw/{kind}/**/*.parquet', hive_partitioning=true)")

print("\n-- 1-second OHLCV bars (first 5 rows of BTCUSDT)")
con.sql("""
    SELECT symbol,
           time_bucket(INTERVAL 1 SECOND, make_timestamp(exch_ts // 1000)) AS bar,
           first(price ORDER BY exch_ts) AS open, max(price) AS high, min(price) AS low,
           last(price ORDER BY exch_ts) AS close, sum(qty) AS volume, count(*) AS n
    FROM trades WHERE symbol = 'BTCUSDT' GROUP BY 1, 2 ORDER BY 2 LIMIT 5
""").show()

print("-- spread (bps) per symbol")
con.sql("""
    SELECT symbol, avg((ask-bid)/((ask+bid)/2)*1e4) AS avg_spread_bps,
           quantile_cont((ask-bid)/((ask+bid)/2)*1e4, 0.99) AS p99_spread_bps
    FROM quotes WHERE bid < ask GROUP BY symbol
""").show()

print("-- aggressor imbalance by minute (buy vol - sell vol)")
con.sql("""
    SELECT symbol, time_bucket(INTERVAL 1 MINUTE, make_timestamp(exch_ts // 1000)) AS minute,
           sum(CASE WHEN buyer_is_maker THEN -qty ELSE qty END) AS net_aggressor_vol
    FROM trades GROUP BY 1, 2 ORDER BY 1, 2 LIMIT 6
""").show()
