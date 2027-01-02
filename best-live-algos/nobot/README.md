# nobot — weather markets: private stations see the degree crossed before METAR. Buy NO on that degree.

**Status: experimental. Run it on paper first. Live only on a chosen tier.**

Private Netatmo weather stations near airports detect temperature changes earlier than the official METAR reports that Polymarket weather markets resolve on. The bot forecasts the next METAR temperature as the last official report plus the median change from nearby stations since that report. If the forecast has crossed a degree boundary by at least a configured margin, and enough fresh station readings exist, it buys NO on that degree.

---

## How it works

- **Core forecast**: next METAR = last METAR + median of station deltas since that METAR. Station absolute levels and old corrections are not used.
- **Signal**: a degree is considered passed if the forecast has gone beyond its boundary by at least the tier's margin (`запас`), and at least the tier's minimum number of stations have fresh readings.
- **Tiers**: `CORE_TIERS=name:margin:min_stations`, e.g. `K2:0.2:3`. One degree produces one signal per tier. A new METAR invalidates the previous forecast.
- Before every purchase the condition is re-checked. `MODE=paper` never spends money. Only the tier named in `MONEY_TIER` can trade live; if it is empty, no real money is used.
- Stations are polled within a radius of the airport. Stale readings and stuck sensors are ignored.
- Supports highest and/or lowest temperature markets for a list of cities/airports.

**Limits**: price corridor `PRICE_MIN`–`PRICE_CAP`, stake as a percentage of the running deposit (reinvested), minimum order size, optional max order and drawdown stop. Hunt window to fill remaining size after a partial FAK.

---

## Run

```bash
pip install polymarket-client
cd best-live-algos/nobot
cp nobot.env.example nobot.env
# also create netatmo.env with NETATMO_CLIENT_ID, NETATMO_CLIENT_SECRET, NETATMO_REFRESH_TOKEN
python nobot.py                  # MODE=paper by default
python nobot.py report           # summary (works while the bot is running)
```

- Live: set `MODE=live`, fill `PK` (and `FUNDER` if needed), and set `MONEY_TIER` to one of the names in `CORE_TIERS`. Never commit your `.env` or `netatmo.env`.
- The bot needs continuous Netatmo access and METAR data. It stores history in a local SQLite DB.

## Builder attribution

Every live order carries the repository's builder code, as in the other bots. The taker fee of this code is **1% of the money spent**; `BUILDER_FEE=0.01` counts it in every paper and live result. Attribution must be preserved in derivatives, see [LICENSE](../../LICENSE).

> Paper results are **not** live guarantees. Not financial advice.
