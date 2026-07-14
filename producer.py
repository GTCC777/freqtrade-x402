#!/usr/bin/env python3
"""freqtrade-x402 producer — feed x402-paid data to a whole fleet of Freqtrade bots.

A standalone websocket server that speaks Freqtrade's External Message Consumer (EMC)
protocol. Consumer bots (stock Freqtrade, nothing installed) add one config block:

    "external_message_consumer": {
        "enabled": true,
        "producers": [
            {"name": "pulse", "host": "127.0.0.1", "port": 8080,
             "secure": false, "ws_token": "CHANGE-ME"}
        ]
    }

and read the data in any strategy via:

    df, la = self.dp.get_producer_df(pair, timeframe, candle_type, producer_name="pulse")

The producer polls one or more x402-payable endpoints (USDC on Base, gasless EIP-3009,
hard per-call budget cap), maintains a candle-aligned rolling frame per feed, and
broadcasts it to every connected bot. ONE paid poll serves the ENTIRE fleet: ten bots
polling a $0.02 endpoint directly every 60s would cost ~$288/day; through this producer
the same fleet costs ~$28.80/day.

Protocol notes (interoperability re-implementation — no Freqtrade code is used here):
  - Frames are always sent FULL and always hold >= 100 rows: Freqtrade full-replaces
    frames of >=100 rows and requests backfills for smaller ones. Fresh feeds are
    seeded with NaN warmup rows (the same "not enough data yet" idiom Freqtrade's own
    indicators produce during startup) that fill in with real values over time.
  - Row dates are candle-open aligned to the feed's timeframe; within a live candle the
    row's values update in place on every poll.
  - DataFrames travel as {"__type__": "dataframe", "__value__": to_json(orient="split")}
    with the date column as int64 epoch-ms, matching Freqtrade's deserializer.

SPDX-License-Identifier: Apache-2.0
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Optional
from urllib.parse import parse_qs, urlparse

import pandas as pd
from websockets.asyncio.server import serve, ServerConnection

from x402_fetcher import build_paying_client, extract_json_path, fetch_paid_json

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("freqtrade-x402")

TIMEFRAME_SECONDS = {"1m": 60, "5m": 300, "15m": 900, "30m": 1800, "1h": 3600, "4h": 14400, "1d": 86400}
MIN_ROWS = 120   # > Freqtrade's FULL_DATAFRAME_THRESHOLD (100) so every send full-replaces
MAX_ROWS = 480
SEND_SPACING_S = 0.6  # Freqtrade throttles producer sends; be a polite peer


class Feed:
    """One paid endpoint mapped to one (pair, timeframe, candle_type) producer key."""

    def __init__(self, cfg: dict[str, Any]):
        self.pair: str = cfg["pair"]
        self.timeframe: str = cfg.get("timeframe", "1h")
        if self.timeframe not in TIMEFRAME_SECONDS:
            raise ValueError(f"unsupported timeframe {self.timeframe} (use {list(TIMEFRAME_SECONDS)})")
        self.candle_type: str = cfg.get("candle_type", "futures")
        self.url: str = cfg["url"]
        self.columns: dict[str, str] = cfg["columns"]  # column name -> dotted json path
        self.poll_seconds: int = max(int(cfg.get("poll_seconds", 60)), 5)
        self.rows: list[dict[str, Any]] = []  # [{"date": epoch_ms, **columns}]

    @property
    def key(self) -> list[Any]:
        return [self.pair, self.timeframe, self.candle_type]

    def _candle_ms(self, now_s: float) -> int:
        tf = TIMEFRAME_SECONDS[self.timeframe]
        return int(now_s // tf) * tf * 1000

    def seed(self) -> None:
        """NaN warmup history so the very first frame already full-replaces (>=100 rows)."""
        tf_ms = TIMEFRAME_SECONDS[self.timeframe] * 1000
        current = self._candle_ms(datetime.now(timezone.utc).timestamp())
        self.rows = [
            {"date": current - i * tf_ms, **{c: math.nan for c in self.columns}}
            for i in range(MIN_ROWS - 1, 0, -1)
        ]

    def update(self, values: dict[str, float]) -> None:
        now_ms = self._candle_ms(datetime.now(timezone.utc).timestamp())
        tf_ms = TIMEFRAME_SECONDS[self.timeframe] * 1000
        if self.rows and self.rows[-1]["date"] == now_ms:
            self.rows[-1].update(values)          # same candle: refresh in place
        else:
            if self.rows:                          # gap candles stay NaN, dates stay contiguous
                d = self.rows[-1]["date"] + tf_ms
                while d < now_ms:
                    self.rows.append({"date": d, **{c: math.nan for c in self.columns}})
                    d += tf_ms
            self.rows.append({"date": now_ms, **values})
        self.rows = self.rows[-MAX_ROWS:]

    def message(self) -> str:
        df = pd.DataFrame(self.rows, columns=["date", *self.columns])
        return json.dumps({
            "type": "analyzed_df",
            "data": {
                "key": self.key,
                "df": {"__type__": "dataframe", "__value__": df.to_json(orient="split")},
                "la": datetime.now(timezone.utc).isoformat(),
            },
        })


class Producer:
    def __init__(self, cfg: dict[str, Any]):
        self.host: str = cfg.get("listen", {}).get("host", "127.0.0.1")
        self.port: int = int(cfg.get("listen", {}).get("port", 8080))
        self.token: str = cfg.get("listen", {}).get("ws_token", "")
        if not self.token or self.token == "CHANGE-ME":
            raise ValueError("set a real listen.ws_token in the config")
        key_env = cfg.get("private_key_env", "X402_PRIVATE_KEY")
        private_key = os.environ.get(key_env)
        if not private_key:
            raise ValueError(f"missing environment variable {key_env} (wallet holding USDC on Base)")
        max_price = Decimal(str(cfg.get("max_price_usdc", "0.10")))
        self.client = build_paying_client(private_key, max_price)
        self.feeds = [Feed(f) for f in cfg["feeds"]]
        for f in self.feeds:
            f.seed()
        self.connections: set[ServerConnection] = set()

    # ---- websocket side -------------------------------------------------------

    async def handler(self, ws: ServerConnection) -> None:
        query = parse_qs(urlparse(ws.request.path).query)
        if query.get("token", [""])[0] != self.token:
            await ws.close(code=4001, reason="unauthorized")
            return
        self.connections.add(ws)
        log.info("consumer connected (%d total)", len(self.connections))
        try:
            async for raw in ws:
                await self.on_request(ws, raw)
        except Exception as exc:  # connection errors are normal churn, not crashes
            log.debug("connection ended: %s", exc)
        finally:
            self.connections.discard(ws)
            log.info("consumer disconnected (%d total)", len(self.connections))

    async def on_request(self, ws: ServerConnection, raw: str | bytes) -> None:
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return
        mtype = msg.get("type")
        if mtype == "subscribe":
            return  # topics are fixed: whitelist + analyzed_df
        if mtype == "whitelist":
            await ws.send(json.dumps({"type": "whitelist", "data": [f.pair for f in self.feeds]}))
            return
        if mtype == "analyzed_df":
            pair = (msg.get("data") or {}).get("pair")
            for f in self.feeds:
                if pair and f.pair != pair:
                    continue
                await ws.send(f.message())
                await asyncio.sleep(SEND_SPACING_S)
            return

    async def broadcast(self, feed: Feed) -> None:
        if not self.connections:
            return
        payload = feed.message()
        for ws in list(self.connections):
            try:
                await ws.send(payload)
            except Exception:
                self.connections.discard(ws)
        await asyncio.sleep(SEND_SPACING_S)

    # ---- paid polling side ----------------------------------------------------

    async def poll_feed(self, feed: Feed) -> None:
        while True:
            try:
                payload = await fetch_paid_json(self.client, feed.url)
                values: dict[str, float] = {}
                for col, path in feed.columns.items():
                    values[col] = float(extract_json_path(payload, path))
                feed.update(values)
                log.info("%s %s <- %s", feed.pair, values, feed.url.split("?")[0])
                await self.broadcast(feed)
            except Exception as exc:
                # Loud failure, no fake rows: the frame simply doesn't advance, and
                # consumers see stale `la`. A silent zero would be worse than a gap.
                log.error("poll failed for %s: %s", feed.pair, str(exc)[:300])
            await asyncio.sleep(feed.poll_seconds)

    async def run(self) -> None:
        async with serve(self.handler, self.host, self.port) as server:
            log.info("producer listening on ws://%s:%d/api/v1/message/ws (%d feeds)",
                     self.host, self.port, len(self.feeds))
            await asyncio.gather(*(self.poll_feed(f) for f in self.feeds))


def main() -> None:
    cfg_path = sys.argv[1] if len(sys.argv) > 1 else "config.json"
    with open(cfg_path) as fh:
        cfg = json.load(fh)
    asyncio.run(Producer(cfg).run())


if __name__ == "__main__":
    main()
