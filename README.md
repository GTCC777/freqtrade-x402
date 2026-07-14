# freqtrade-x402 — one paid data feed, your whole bot fleet

A standalone **producer** for [Freqtrade](https://www.freqtrade.io)'s built-in
[Producer/Consumer mode](https://www.freqtrade.io/en/stable/producer-consumer/) that
buys data from [x402](https://x402.org)-payable APIs (per-call USDC micropayments on
Base, gasless for the payer) and streams it to every connected bot.

```
                                   ┌─▶ freqtrade bot #1  (config change only)
paid API ──▶ producer (pays $0.02) ─┼─▶ freqtrade bot #2
   402 ◀── signs USDC, retries      └─▶ freqtrade bot #N
```

**Why:** ten bots polling a $0.02 endpoint directly every 60s costs ~$288/day.
The same ten bots behind one producer cost **~$28.80/day** — one payment per tick,
fanned out to the fleet. No accounts, no API keys, no subscription: the producer's
wallet pays exactly the calls it makes, with a hard per-call budget cap.

Consumer bots run **stock Freqtrade** — nothing to install on them.

## Quick start

1. **Producer host** (any machine your bots can reach):

   ```bash
   pip install "x402[evm,httpx]" websockets pandas
   cp config.example.json config.json     # edit feeds, port, ws_token
   export X402_PRIVATE_KEY=0x...          # wallet holding USDC on Base (no ETH needed)
   python3 producer.py config.json
   ```

   Payments are gasless [EIP-3009](https://eips.ethereum.org/EIPS/eip-3009)
   authorizations — the seller's facilitator submits the transaction. Use a dedicated
   hot wallet with a few dollars of USDC.

2. **Each bot** — add to `config.json` (stock Freqtrade config):

   ```json
   "external_message_consumer": {
     "enabled": true,
     "producers": [
       {"name": "pulse", "host": "127.0.0.1", "port": 8080,
        "secure": false, "ws_token": "CHANGE-ME"}
     ]
   }
   ```

3. **In any strategy:**

   ```python
   from freqtrade.enums import CandleType

   def populate_indicators(self, dataframe, metadata):
       ext, la = self.dp.get_producer_df(
           "ETH/USDT:USDT", "1h", CandleType.FUTURES, producer_name="pulse")
       if ext is not None and not ext.empty:
           dataframe = dataframe.merge(
               ext, on="date", how="left").ffill()
       return dataframe
   ```

   FreqAI users: merge the same columns in `feature_engineering_standard()` and prefix
   with `%-` to make them model features.

## Feed configuration

Each feed maps one paid endpoint to one `(pair, timeframe, candle_type)` producer key:

```json
{
  "pair": "ETH/USDT:USDT",
  "timeframe": "1h",
  "candle_type": "futures",
  "url": "https://cryptopulse.theaslangroupllc.com/api/funding-check?coin=ETH",
  "columns": {
    "funding_annualized_pct": "markets.0.funding_annualized_pct",
    "oi_usd": "markets.0.open_interest_usd"
  },
  "poll_seconds": 60
}
```

`columns` maps output column names to dotted JSON paths in the endpoint's response —
one paid call can populate many columns. Cost = `86400 / poll_seconds × price × feeds`
(shared by the entire fleet), capped per-call by `max_price_usdc`.

## Design notes

- **Always full frames, ≥120 rows.** Freqtrade full-replaces frames of ≥100 rows and
  requests backfills for smaller ones; fresh feeds are seeded with NaN warmup rows
  (the same "not enough data yet" idiom Freqtrade indicators produce during startup)
  that fill with real values over time. Candle dates are timeframe-aligned; the live
  candle's values update in place between candles.
- **Loud failures, no fake rows.** A failed poll logs an error and the frame simply
  doesn't advance — consumers see a stale `la` timestamp, never a silent zero.
- **Budget-capped.** Any 402 challenge above `max_price_usdc` is refused.
- **Protocol interop, zero GPL code.** This producer re-implements Freqtrade's
  documented EMC wire protocol (plain JSON over websockets) and imports nothing from
  Freqtrade — which is why it can be Apache-2.0. Tested against Freqtrade 2026.6's
  actual `ExternalMessageConsumer`.

## Example endpoints to point it at

| Endpoint | Price | Columns worth extracting |
|---|---|---|
| `cryptopulse…/api/funding-check?coin=ETH` | $0.02 | annualized funding, open interest |
| `cryptopulse…/api/funding-arb-scan` | $0.05 | best cross-venue funding spread |
| `cryptopulse…/api/volatility-check?coin=BTC` | $0.02 | realized vol, NATR, Bollinger width |
| `cryptopulse…/api/equity-marks?symbol=TSLA` | $0.03 | stock/commodity/FX mark **24/7 incl. weekends**, 24h change |
| `cryptopulse…/api/mark-quality?symbol=SKHX` | $0.03 | HIP-3 price trust score, oracle divergence (bps) |
| `cryptopulse…/api/lending-rates?token=USDC` | $0.03 | native borrow/supply APR, utilization |
| `cryptopulse…/api/event-odds?q=fed` | $0.03 | real-money FOMC / event implied odds |
| `cryptopulse…/api/whale-positions?address=0x…` | $0.03 | any wallet's net long/short skew |
| `macropulse…/api/macro/bls-series?series=cpi` | $0.02 | US CPI with computed YoY |

Full catalog (~900 endpoints, each with `/pricing.md` + `/llms.txt`):
https://pulse.theaslangroupllc.com — but the producer works with **any** x402 endpoint,
not just ours.

Single-bot users who'd rather skip the producer: the same pattern exists for direct
in-strategy fetching — see [hummingbot-x402](https://github.com/GTCC777/hummingbot-x402)
for the equivalent Hummingbot component.

## License

Apache-2.0. Not affiliated with or endorsed by the Freqtrade project. Data feeds are
inputs, not trading advice. Operated by The Aslan Group LLC (info@theaslangroupllc.com).
