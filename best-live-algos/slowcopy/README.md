# slowcopy — copy a short list of slow traders, one bet per market, only before the event starts

**Status: experimental. Replay shows positive results on selected traders; paper run is the real test. Run it on paper first.**

Copies a fixed short list of traders. When one of them puts at least `MIN_TRADER_USD` into one side of a market for the first time, the bot buys the same side once (FAK), worst price = his price + `MAX_SLIPPAGE`, never above `MAX_PRICE`.

Not copied: markets whose game has already started, a trader who holds both sides, a market the bot has already traded, later additions by the same trader.

By default the bet is held to resolution. When the trader sells ≥ `SELL_SHARE` of his position the achievable price is recorded; set `COPY_SELLS=true` to sell for real.

---

## Replay (up to 150 days, five traders, before the start only)

At the prices really paid 3 s after each entry, fees included:

- Hold to the end: **+27% per bet** (90% interval +18% … +37%)
- Following his sales: **+24%**

The traders were picked on these data, so expect clearly less. That is what the paper run is for.

---

## Builder attribution

Every live order carries the repository's builder code, as in the other bots. The taker fee of this code is **1% of the money spent**; `BUILDER_FEE=0.01` counts it in every paper and live result. Attribution must be preserved in derivatives, see [LICENSE](../../LICENSE).

---

## Run

```bash
pip install aiohttp websockets polymarket-client
cd best-live-algos/slowcopy
cp slowcopy.env.example slowcopy.env
# edit TRADERS= name:0xaddress, ...
python slowcopy.py slowcopy.env           # MODE=paper by default
```

- `POLYGON_WS_URL` — Polygon WebSocket (Alchemy etc.). Without it fills are seen later via RTDS and polling.
- Live: `MODE=live`, `PK`, and `FUNDER` if needed. Never commit your `.env`.
- Winning positions are **not** redeemed automatically — redeem them in the Polymarket app.

> Paper and replay are **not** live guarantees. Not financial advice.
