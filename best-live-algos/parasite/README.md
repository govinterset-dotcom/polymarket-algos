# parasite — conveyor that finds, tests and copies traders

**Status: experimental. A profit is not proven yet. Run it on paper first.**

Unlike its neighbours in this folder, parasite does not trade its own signal. It watches the Polymarket trade stream, checks the history of active wallets, copies the promising ones on paper at **our** order book price, and puts money only behind those that hold up. Traders move up and down the levels by themselves.

---

## How it works

| Level | What has to be true | Money |
|-------|---------------------|-------|
| 0 intake | wallet seen buying in 3 markets of the stream | – |
| 1 copyable | the bet can be bought before the game starts, at most 5¢ above his price | – |
| 2 taker | at least 50% of his last 100 entries are market buys, not filled limit orders | – |
| 3 freeze | at least 30% of his bets are decided within 3 days | – |
| 4 history | 50+ markets, 15+ decided events in 150 days, `z >= 1.5`, not a market maker | – |
| 5 **sandbox** | every new bet is copied on paper from the live book | paper |
| 6 **advance** | very strong history (`z >= 2.5`), copies not negative | 0.5% of capital |
| 7 **battle** | 5+ decided copies with `z >= 2`, last 10 not negative | 1% of capital |

`z` is the average result per event divided by its standard error: 2 means it is hardly luck.

**Drop:** copies turn negative (`z < 0`) or the last 10 are negative → back to the sandbox. History fails → reserve.

**Why takers only:** a trader with resting limit orders is filled when somebody dumps into him. By the time the fill is visible, that price is gone.

**Limits:** price up to 0.70, 10% of capital per trader in 24 h, 15% per trader, 5% per event, 80% in total. In live mode, no new entries at a 30% drawdown.

**Insiders** are a separate watch list with no money: young wallets that put $2000+ into one market at a low price.

---

## Statistics

Replay, 90 days (27 Sep – 26 Dec 2026), start **$1000**, 1% per bet in battle and 0.5% in advance. Exchange fee and 1% builder fee are paid. An entry counts only if a **real trade within our limit** happened after the trader's fill, starting 3 s later. Order book depth is not modelled, and bets still open at the end are valued at the market price.

| Wait for the price | Money bets | Result | Max drawdown | Without best trader | Without best three |
|--------------------|-----------|--------|--------------|---------------------|--------------------|
| **2 min (default)** | 893 (~10/day) | **$1171 (+17%)** | 17% | $1071 | **$926** |
| 10 min | 1096 (~12/day) | $1267 (+27%) | 19% | $1157 | $1010 |

| Check (2 min) | Result |
|---------------|--------|
| Average per money bet, equal stakes | +6.6%, 90% interval **−1% … +14%** |
| All sandbox copies, no selection | +0.3% (n = 6354) |
| Only wallets picked blindly | $927 |
| Only wallets taken from leaderboards | $1318 |
| Days up / down | 40 / 50 |

**How to read it**

- The interval includes zero and the result depends on a few traders, so this is **not** evidence of a stable edge.
- The rules were tuned on the same 90 days. Expect less than the table shows.
- The profit came from wallets found on leaderboards, which is where hindsight is strongest. Blindly picked wallets lost money.
- Selected bets did better than unselected copies (+6.6% against +0.3%), but the gap is within what luck can produce.

**Paper on live books:** just started, no settled money bets yet. Results will be added when there are enough of them.

---

## Potential

What speaks for the design: about 10 money bets a day, money behind 92 different traders in the replay, and many market categories instead of one.

What has to be shown before live money:

1. **200–300 settled money bets on paper** with a positive average after fees.
2. Still positive without the best trader and without the best single bet.
3. Average entry no more than 2–3¢ worse than the trader's price.

If any of the three fails, treat parasite as a research tool for finding traders, not as a source of income.

---

## Run

```bash
pip install aiohttp websockets polymarket-client
cd best-live-algos/parasite
cp parasite.env.example parasite.env
python parasite.py parasite.env           # MODE=paper by default
python parasite.py parasite.env report    # summary, works while the bot is running
```

- `POLYGON_WS_URL` — Polygon WebSocket address (Alchemy, for example). Without it fills are seen later, through RTDS and polling.
- Live: `MODE=live`, `PK`, and `FUNDER` if needed. The sandbox is taken over from paper. Never commit your `.env`.
- The bot starts with 280 public wallets that passed the research, then keeps adding and removing traders itself.

## Builder attribution

Every live order carries the repository's builder code, as in the other bots. The taker fee of this code is **1% of the money spent**; `BUILDER_FEE=0.01` counts it in every paper and live result. Attribution must be preserved in derivatives, see [LICENSE](../../LICENSE).

> Paper and replay are **not** live guarantees. Not financial advice.
