# Data-Pipeline

A Python pipeline for market tick data. It collects trades and best bid/ask quotes from a crypto exchange websocket, stores them as partitioned Parquet, cleans and aligns them with Polars, and runs SQL on the files with DuckDB.

## What it does

1. **Collect** (collector.py): async websocket client that stamps every message with the local receive time, buffers rows, and writes a new Parquet file every 30 seconds. It reconnects with backoff and logs each disconnect, so gaps in the data can be identified later.
2. **Store** (common.py): Parquet with zstd compression, partitioned as date=/hour=/symbol=. Each flush writes new files and never appends, so a crash cannot corrupt earlier data.
3. **Clean and align** (process.py):
   - removes duplicate trades, zero or negative prices and quantities, crossed quotes, and price spikes
   - joins each trade to the last quote that arrived before it (as-of join)
   - prints a data-quality report: rows dropped, latency percentiles, quote age, gaps, and agreement between inferred and exchange-reported trade side
4. **Query** (query.py): DuckDB queries directly on the Parquet files: 1-second OHLCV bars, spread statistics, and buy/sell imbalance.

## Quick start (no network needed)

```
python -m venv .venv
.venv\Scripts\Activate.ps1        # Windows PowerShell
# source .venv/bin/activate       # macOS / Linux
pip install -r requirements.txt

python synth.py      # generates dirty synthetic data
python process.py    # clean, align, quality report
python query.py      # DuckDB queries
```

For live data: python collector.py (stop with Ctrl+C; remaining data is flushed on exit).

## Design decisions

- **Timestamps.** Spot best-bid/ask updates have no exchange timestamp, but trades do. Trades and quotes are joined on local receive time, since both come from the same clock and connection. The tradeoff is that network delay shifts both streams, so latency is measured separately.
- **Immutable files.** One new file per flush gives crash safety, at the cost of many small files (see Limitations).
- **Parquet, Polars, DuckDB.** Columnar storage means queries read only the columns they need. DuckDB queries the files with no loading step, and Polars handles the transformations.

## Testing

The cleaning logic was tested on synthetic data with injected duplicates, a +50% price spike, a zero-quantity trade, and crossed quotes. The pipeline removed exactly the injected bad rows.

## Results

| Metric | Value |
|---|---|
| Source | Binance.US websocket (BTCUSDT, ETHUSDT), collected on GitHub Actions |
| Collection period | One 300-minute session |
| Rows collected | 20,470 trades, 410,772 quotes |
| Latency p50 / p99 | 52.0 ms / 61.6 ms (receive time minus exchange time, includes clock offset) |
| Rows dropped by cleaning | 0 (real data was already clean) |
| Trade-side agreement | 60.2% (quote test vs exchange flag) |
| Disconnects | Not measured in this run |

## Limitations and next steps

- Only top-of-book quotes are collected, not the full order book.
- No automated compaction of small Parquet files.
- Unit tests cover the cleaning and alignment logic (run automatically in CI); there are no tests for the live collector.
- Trade side is inferred from quotes and compared against the exchange flag; no further classification is attempted.
- Planned: depth stream with sequence-gap detection, compaction job, automated tests with CI.
