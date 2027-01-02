# Polymarket Algorithms

<a href="https://launchpoly.com/tools/polymarket-algos?ref=badge" target="_blank" rel="noopener">
  <img src="https://launchpoly.com/api/badges/polymarket-algos?size=medium&theme=light" alt="polymarket-algos — Featured on LaunchPoly" width="150" height="44" />
</a>

[![Featured on LaunchPoly](https://launchpoly.com/api/badges/polymarket-algos?size=medium&theme=light)](https://launchpoly.com/tools/polymarket-algos?ref=badge)

<!-- LaunchPoly badge (verifier): https://launchpoly.com/api/badges/polymarket-algos -->

Open research workspace for **Polymarket** short-horizon markets (BTC/ETH up-down 5m / 15m): live-style Python bots, fee-aware backtests, and **historical datasets** (order-book paths + Binance seconds).

The goal is simple: anyone — researchers, traders, or **AI agents** — can clone the repo, load the data, and test or invent strategies without reinventing market plumbing.

> Paper / historical results are **not** guarantees of live performance. Fees (taker + optional builder) matter. Several algorithms below also have **real-orderbook paper runs** (live asks, depth, fees) that confirm the edge survives real books.

---

## Recently added

### [nobot](best-live-algos/nobot/) — weather markets: private stations ahead of METAR, buy NO on crossed degree

**Status: experimental. Run it on paper first. Live only on the tier named in MONEY_TIER.**

Private Netatmo weather stations near airports detect temperature changes earlier than the official METAR reports that resolve Polymarket weather markets. The bot forecasts the next METAR as the last official report plus the median change reported by nearby stations since that report. When the forecast has crossed a degree boundary by at least a configured margin and enough fresh station readings exist, it buys NO on that degree.

Tiers are configured as `CORE_TIERS=name:margin°:min_stations`. A new METAR invalidates the previous forecast. The condition is re-checked before every purchase.

Every live order carries the repository's builder code. `BUILDER_FEE=0.01` (1% of money spent) is counted in all results.

Full run instructions, builder attribution and caveats: see [best-live-algos/nobot/README.md](best-live-algos/nobot/README.md).

> Paper results are **not** live guarantees. Not financial advice.

### [parasite](best-live-algos/parasite/) — conveyor that finds, tests and copies traders

**Status: experimental. A profit is not proven yet. Run it on paper first.**

Unlike its neighbours in this folder, parasite does not trade its own signal. It watches the Polymarket trade stream, checks the history of active wallets, copies the promising ones on paper at **our** order book price, and puts money only behind those that hold up. Traders move up and down the levels by themselves.

**You can tune the funnel parameters and filters yourself** to improve results. The general idea is a stable sieve that, in dynamics, keeps selecting the best wallets for copying.

#### How it works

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

#### Statistics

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

#### Potential

What speaks for the design: about 10 money bets a day, money behind 92 different traders in the replay, and many market categories instead of one.

What has to be shown before live money:

1. **200–300 settled money bets on paper** with a positive average after fees.
2. Still positive without the best trader and without the best single bet.
3. Average entry no more than 2–3¢ worse than the trader's price.

If any of the three fails, treat parasite as a research tool for finding traders, not as a source of income.

Full run instructions, builder attribution and caveats: see [best-live-algos/parasite/README.md](best-live-algos/parasite/README.md).

> Paper and replay are **not** live guarantees. Not financial advice.

### [slowcopy](best-live-algos/slowcopy/) — copy a short list of slow traders, one bet per market, only before the event starts

**Status: experimental. Replay shows positive results on selected traders; paper run is the real test. Run it on paper first.**

Copies a fixed short list of traders. When one of them puts at least `MIN_TRADER_USD` into one side of a market for the first time, the bot buys the same side once (FAK), worst price = his price + `MAX_SLIPPAGE`, never above `MAX_PRICE`.

Not copied: markets whose game has already started, a trader who holds both sides, a market the bot has already traded, later additions by the same trader.

By default the bet is held to resolution. When the trader sells ≥ `SELL_SHARE` of his position the achievable price is recorded; set `COPY_SELLS=true` to sell for real.

#### Replay (up to 150 days, five traders, before the start only)

At the prices really paid 3 s after each entry, fees included:

- Hold to the end: **+27% per bet** (90% interval +18% … +37%)
- Following his sales: **+24%**

The traders were picked on these data, so expect clearly less. That is what the paper run is for.

Every live order carries the repository's builder code. `BUILDER_FEE=0.01` (1% of money spent) is counted in all results.

Full details: [best-live-algos/slowcopy/README.md](best-live-algos/slowcopy/README.md).

> Paper and replay are **not** live guarantees. Not financial advice.

---

## Best live algorithms

Curated signals with **path** notes and **paper** cuts where we have them. See **[best-live-algos/](best-live-algos/)**.

- **[mojo](best-live-algos/mojo/)** — BTC 5m **leader at 25% of the window, ask ≥ 0.95** (`leader_25_095_100` only). Path: n≈208, WR≈99%, all weeks green, ~6 trades/day; paper 23–26 Nov: 39/39 wins. Small edge after fees — high-WR “crumbs”, not high ROI.
- **[path_z](best-live-algos/path_z/)** — BTC 5m/15m **role + Binance residual-z**. Live core: `15m_U_fav_20/25/40` + `5m_L_vs_35/40`. Path: U_fav block ~+$243 (n≈1.3k, low WR); L_vs_35/40 ~+$135 (WR≈84%). Paper (~21h, wider set) net negative until L_vs_25/30 and multi-stack are disabled; U_fav alone stayed green.
- **[sniper](best-live-algos/sniper/)** — heatmap **time×price pockets** (12×5m + 7×15m) with path claim ROI ≥ +4% and 3/3 folds > 0. Paper full stack: WR ~33%, **net negative** (late longshot underdogs failed). Whitelist before live; not a blind 19-rule run.
- **[streak-ladder](best-live-algos/streak-ladder/)** — **for risk-takers**: underdog **win-after-win** pockets on the time×price grid; after-win **arm** → ladder levels 2…L ($5/level); **cycle_net = pocket − initial**. Path paper: best pocket ~+$2–2.4k @ L≈7; aggressive stack / long tails can print **large $** on historical dumps — **recompute yourself**; variance is the product, not a calm drip.
  - **Real-orderbook paper:** 68 trades, WR 45.6%, volume 5 880 USDC → **Net +2 492 USDC · ROI +42.4%**. Star signal `5m_10_048` (20 trades, 70% WR, +2 986). **Edge works hard on live books.**
- **[parasite](best-live-algos/parasite/)** — **experimental** conveyor that finds, paper-tests and copies traders. Replay 90 days, fees in: $1000 → $1171, drawdown 17%, but $926 without the best three traders. **Profit not proven**, paper only for now. See detailed description in [Recently added](#recently-added) above.
- **[slowcopy](best-live-algos/slowcopy/)** — copies a short fixed list of slow traders, one bet per market, only before the event starts. Replay on selected traders: +27% per bet hold-to-end (90% interval +18..+37%). Paper is the real test. See [Recently added](#recently-added).
- **[nobot](best-live-algos/nobot/)** — **experimental** weather markets bot. Private Netatmo stations near airports see the degree crossed before official METAR; buys NO. Paper by default, live only on chosen tier. See [Recently added](#recently-added).

---

## Layout

```
polymarket-algos/
  best-live-algos/     # curated live-oriented signals (mojo, path_z, sniper, streak-ladder, …)
  algorithms/          # strategy code + env examples (research set)
  datasets/            # historical data + schema docs (updated over time)
  <legacy folders>/    # older one-folder-per-bot layout still present at repo root
  README.md
  LICENSE
```

| Path | Purpose |
|------|---------|
| **[best-live-algos/](best-live-algos/)** | Shortlist with path + paper notes |
| **[algorithms/](algorithms/)** | Runnable bots used in recent research (comeback, rozi, ineff, crossreb, …) |
| **[datasets/](datasets/)** | Path JSONL (per-second book) and BTC seconds parquet; **data will grow and improve** |
| Root strategy folders | Historical collection (gozi, flash, boxarb, …) — same license |

**Datasets coverage (path):** unique markets (windows) **~12 600** — of which **BTC 5m ≈ 7 000**, **BTC 15m ≈ 3 200** (plus ETH/SOL/XRP in some dumps). See [datasets/](datasets/).

---

## Best paper results (research bots on repo data)

Offline replays on archives under **[datasets/](datasets/)** (order-book paths ± BTC seconds). Fee model: taker ≈ `0.07 × p × (1−p)` per share + ~1% builder. Fixed stake in tables. **Not live performance.**

### Strongest cuts we measured

| Algorithm / slice | Data | n | WR | ROI (fees in) | Notes |
|-------------------|------|---|-----|---------------|--------|
| **ineff — lead only** (spot move ≥0.2% in 5m + residual edge, ask < 0.60) | BTC 15m paths ∩ seconds (~14.7d overlap) | **75** | **~56%** | **~+30%** | Best single slice; max loss streak ~4 |
| **ineff — lead + false_dump** | same | **185** | **~37%** | **~+10%** | false_dump alone was weak / negative |
| **crossreb — rebound only** (mid was ≤0.25, then ask ∈ [0.70, 0.85], frac≥0.50) | BTC 15m full path (~43d) | **874** | **~76%** | **~+1.4%** | Only stably non-negative crossreb slice; folds ~+3.6% / +0.6% / −0.2%; ~20/day |
| **crossreb — cross** (below 0.65 → thr 0.70, ask≤0.80) | same | ~3020 | ~72% | **~−4%** | High frequency (~70/day); all folds negative on this dump |
| **crossreb — both** | same | ~3894 | ~73% | **~−2.8%** | Cross drag dominates rebound |
| **rozi** (book dump tiers, e.g. soft streak filters) | 15m paths | often small n | ~30–45% in tight grids | **fragile** | Edge sensitive to window length / FAST_S; weekly decay |
| **comeback** (underdog / pocket rules) | 5m+15m paths | varies | zone-dependent | mixed | Some frac zones toxic — filter |
| **mojo / leader_25** | BTC 5m path | **208** | **~99%** | small + after fees | Isolated leader ask≥0.95 @25%; paper 39/39 |
| **path_z U_fav core** | path ∩ seconds | ~1.3k | ~26% | positive $ sum | Payoff-driven underdog + fav z |
| **path_z L_vs 35/40** | path ∩ seconds | ~1.5k | ~84% | small + | Thin leader + vs residual |
| **sniper heatmap tops** | path claim ROI≥4% 3 folds | 19 pockets | — | claim + | Paper full stack red (longshots) |
| **streak-ladder** (after-win underdog ladder) | BTC underdog time×price grids | pocket-dependent | series / PWW-driven | **large $ path sums possible** (e.g. ~+$2–2.4k on `5m_25_048` @ L≈7; multi-signal / long-tail runs much higher) | **Mental experiment** — recompute; max cycle loss = init; boost is tail. **Real-orderbook paper: +42% ROI, +2.5k net** |

**crossreb detail:** on the full BTC 15m path archive, **rebound-only** stayed near flat-to-slightly-positive after fees (~+1.4% ROI, ~20 trades/day). Default **cross** alone is negative (~−4%) at high n — the older docstring “+2.5%” does **not** reproduce on this dump. Prefer `ENABLE_CROSS=false` + rebound defaults for paper follow-ups, then re-check folds.

**Takeaway:** the **clearest paper plus** was **ineff lead** on path+spot. Unfiltered path-only rules on full BTC 5m/15m paths were typically **−3% to −7% ROI after fees** at high n. **mojo** is high-WR crumbs; **path_z** mixes low-WR payoff pockets with thin high-WR leader-vs; **sniper** needs a whitelist after paper longshot failure; **streak-ladder** is a **boost-oriented** path experiment that already shows **strong real-orderbook paper results** (high ROI).

### Other 5m / 15m bots (potential + path checks)

| Bot | Idea | Path replay (BTC) | Potential |
|-----|------|-------------------|-----------|
| **[closer](closer/)** | Leader last ~3–5s | WR ~85–90%, ask ~0.93–0.95 → **ROI negative** as taker | Cap max ask / maker |
| **[gozi](gozi/)** | Late impulse last ~30s on 5m | n~700, WR~81%, ask~0.89, **ROI ~−10%** | Ask filters |
| **[dozi](dozi/)** | Impulse + volume | Same class as gozi | Strict timing + ask cap |
| **[flash](flash/)** | CEX flash → PM | Needs CEX tape; related to ineff lead | High if lag stable |
| **[chainlink_edge](chainlink_edge/)** | Oracle vs book | Needs oracle feed | Structural |
| **[boxarb](boxarb/)** | Nested 5m/15m/4h | Multi-TF books | Rare arb |
| **[preladder](preladder/)** | Both-sides grid | Stress-test path | Maker research |
| **[streakbot](streakbot/)** / **[udogq](udogq/)** | Series / underdog+σ | Filters on top of other signals | Confirm / residual |

**Late-leader proxies (fees in):** last 30s bid≥0.80 on 5m → WR~82%, ROI **~−10%**; last 60s bid≥0.75 ask≤0.90 on 15m → WR~81%, ROI **~−4%**.

### Path-only baselines (full BTC dumps)

| Rule | TF | n (order) | WR | ROI |
|------|----|-----------|-----|-----|
| Cross ~0.70, ask ≤ 0.80 | 15m / 5m | ~2.8k / ~5.9k | ~73–74% | **−3…−5%** |
| Cheap leader 0.55–0.70 | 15m / 5m | ~2.7k / ~5.5k | ~61–63% | **−5…−7%** |
| Underdog 0.25–0.40 | 15m / 5m | ~2.7k / ~5.4k | ~32–33% | **−5…−7%** |
| Corridor 0.30–0.45 | 15m / 5m | ~2.8k / ~5.9k | ~38% | **~−5%** |

### How to push results further

Tighten **max ask**, **frac**, one entry per reason, skip true dumps, require **spot lead** where seconds exist; always report folds and loss streaks. PRs that reproduce grids on `datasets/` are welcome.

---

## For humans and AI agents

1. **Backtest** on real 5m/15m windows (winner + bid/ask path).
2. **Join** book paths with Binance seconds for spot–book edge.
3. **Compare** under the same fee model.
4. **Iterate with an AI agent** on `datasets/README.md` + a bot folder.

```text
Load datasets/README.md and algorithms/<name>.
Replay BTC 5m/15m path JSONL with fee+builder.
Report n, WR, ROI, max loss streak, and 3 time folds.
Do not claim live profitability from paper alone.
```

---

## Quick start

```bash
git clone https://github.com/govinterset-dotcom/polymarket-algos.git
cd polymarket-algos
python -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
cd algorithms
cp comeback.env.example comeback.env   # PAPER=true
python comeback.py
```

Or the curated live shortlist:

```bash
cd best-live-algos/mojo && python mojo.py
cd best-live-algos/path_z && python path_z.py
cd best-live-algos/sniper && python sniper.py   # after uploading .py
cd best-live-algos/streak-ladder   # ladder_lib + env.example; wire or drop full bot
cd best-live-algos/parasite && python parasite.py parasite.env
cd best-live-algos/slowcopy && python slowcopy.py slowcopy.env
cd best-live-algos/nobot && python nobot.py
```

Datasets: **[datasets/README.md](datasets/README.md)**.

---

## Builder attribution

Private keys and funders are **never** committed — only `*.env.example`.

---

## License

Polymarket Builder Attribution Source-Available License 1.0 — see [LICENSE](LICENSE).

## Additional July 2026 pre-TWAP order-book and trade archive

Four BTC/ETH archives under [datasets/paths/](datasets/paths/): **2,567 unique windows**, July 6–19, 2026 (pre-TWAP). See [datasets/README.md](datasets/README.md). Do not assume transfer to post-TWAP regime.
