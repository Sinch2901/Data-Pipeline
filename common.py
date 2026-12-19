"""Shared schemas + Parquet writer. Raw data is hive-partitioned:
data/raw/<kind>/date=YYYY-MM-DD/hour=H/symbol=SYM/<uuid>-0.parquet
Every flush writes NEW files (never appends), so a crash can't corrupt old data."""
import uuid
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

RAW = Path("data/raw")

TRADE_SCHEMA = pa.schema([
    ("recv_ts", pa.int64()),      # ns since epoch, OUR clock when message arrived
    ("exch_ts", pa.int64()),      # ns since epoch, exchange's trade time
    ("symbol", pa.string()),
    ("trade_id", pa.int64()),
    ("price", pa.float64()),
    ("qty", pa.float64()),
    ("buyer_is_maker", pa.bool_()),  # True => seller was the aggressor
])
QUOTE_SCHEMA = pa.schema([
    ("recv_ts", pa.int64()),      # spot bookTicker has NO exchange timestamp
    ("symbol", pa.string()),
    ("update_id", pa.int64()),
    ("bid", pa.float64()), ("bid_qty", pa.float64()),
    ("ask", pa.float64()), ("ask_qty", pa.float64()),
])
SCHEMAS = {"trades": TRADE_SCHEMA, "quotes": QUOTE_SCHEMA}
PART_COLS = ["date", "hour", "symbol"]


def write_batch(kind: str, rows: list[dict], root: Path = RAW) -> int:
    if not rows:
        return 0
    schema = (SCHEMAS[kind]
              .append(pa.field("date", pa.string()))
              .append(pa.field("hour", pa.int32())))
    for r in rows:
        dt = datetime.fromtimestamp(r["recv_ts"] / 1e9, tz=timezone.utc)
        r["date"], r["hour"] = dt.strftime("%Y-%m-%d"), dt.hour
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_to_dataset(
        table, root_path=str(root / kind), partition_cols=PART_COLS,
        basename_template=f"{uuid.uuid4().hex}-{{i}}.parquet",
        existing_data_behavior="overwrite_or_ignore", compression="zstd",
    )
    return len(rows)
