"""Live tick collector: Binance public websocket -> buffered -> Parquet.
Run:  python collector.py            (Ctrl+C flushes and exits cleanly)
If binance.com is blocked where you are, change HOST to stream.binance.us:9443."""
import asyncio, json, time
from pathlib import Path

import websockets
from common import RAW, write_batch

SYMBOLS = ["btcusdt", "ethusdt"]
HOST = "stream.binance.com:443"
FLUSH_SECS, FLUSH_ROWS = 30, 50_000

buf = {"trades": [], "quotes": []}


def handle(msg: dict, recv_ts: int) -> None:
    d = msg.get("data", msg)
    if d.get("e") == "trade":
        buf["trades"].append({
            "recv_ts": recv_ts, "exch_ts": int(d["T"]) * 1_000_000,
            "symbol": d["s"], "trade_id": int(d["t"]),
            "price": float(d["p"]), "qty": float(d["q"]), "buyer_is_maker": bool(d["m"]),
        })
    elif "u" in d and "b" in d and "a" in d:  # bookTicker (best bid/ask)
        buf["quotes"].append({
            "recv_ts": recv_ts, "symbol": d["s"], "update_id": int(d["u"]),
            "bid": float(d["b"]), "bid_qty": float(d["B"]),
            "ask": float(d["a"]), "ask_qty": float(d["A"]),
        })


async def flush() -> None:
    loop = asyncio.get_running_loop()
    for kind in buf:
        rows, buf[kind] = buf[kind], []       # swap buffer (single-threaded => safe)
        n = await loop.run_in_executor(None, write_batch, kind, rows)  # don't block the socket
        if n:
            print(f"[{time.strftime('%H:%M:%S')}] flushed {n:>6} {kind}")


async def flusher() -> None:
    while True:
        await asyncio.sleep(FLUSH_SECS)
        await flush()


def log_reconnect(reason: str) -> None:
    """Gaps in data must be knowable later: log every disconnect with a timestamp."""
    RAW.mkdir(parents=True, exist_ok=True)
    with open(RAW / "_reconnects.jsonl", "a") as f:
        f.write(json.dumps({"ts_ns": time.time_ns(), "reason": reason}) + "\n")


async def run() -> None:
    streams = "/".join(f"{s}@trade/{s}@bookTicker" for s in SYMBOLS)
    url = f"wss://{HOST}/stream?streams={streams}"
    task, backoff = asyncio.create_task(flusher()), 1
    try:
        while True:
            try:
                async with websockets.connect(url, ping_interval=20, max_queue=None) as ws:
                    print("connected"); backoff = 1
                    async for raw in ws:
                        handle(json.loads(raw), time.time_ns())  # stamp ASAP
                        if len(buf["trades"]) + len(buf["quotes"]) >= FLUSH_ROWS:
                            await flush()
            except (websockets.ConnectionClosed, OSError, asyncio.TimeoutError) as e:
                log_reconnect(repr(e)); print(f"disconnected ({e!r}); retry in {backoff}s")
                await asyncio.sleep(backoff); backoff = min(backoff * 2, 60)
    finally:
        task.cancel(); await flush()


if __name__ == "__main__":
    try:
        asyncio.run(run())
    except KeyboardInterrupt:
        print("stopped")
