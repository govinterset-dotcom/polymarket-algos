# Best live algorithms

Curated signals with **path** notes and **paper** cuts where we have them. Several now also have **real-orderbook paper runs** (live asks / depth / fees) — the edge survives real books.

---

## mojo — `leader_25_095_100`

Single rule: BTC 5m **leader @ 25%**, ask **≥ 0.95**.

| Path | Paper |
|------|--------|
| n=208, WR≈99%, sum ~+$16 @ $5, 6/6 weeks | 39/39, ~+$2.3 (23–26 Nov) |

High-WR crumbs. Details: **[mojo/](mojo/)**.

---

## path_z — role + residual-z

Live core: `15m_U_fav_20/25/40` + `5m_L_vs_35/40`.

| Block | Path | Paper (~21h, wider set) |
|-------|------|-------------------------|
| U_fav | ~+$243 (n≈1.3k, WR≈26%) | U_fav rules green (~+$81) |
| L_vs 35/40 | ~+$135 (WR≈84%) | Early L_vs_25/30 dragged full run |

Details: **[path_z/](path_z/)**.

---

## sniper — heatmap tops (19 pockets)

Time×price bins with path claim **ROI ≥ +4%**, **3/3 folds > 0** (12×5m + 7×15m).

| Path claim | Paper (full stack) |
|------------|--------------------|
| Heatmap filter on BTC path | WR ~33%, **net negative**; late longshot underdogs (~0% WR) |

Narrow before live; do not run all 19 blind. Details: **[sniper/](sniper/)**.

---

## streak-ladder — underdog win-run ladder (**for risk-takers**)

**Mental experiment / path paper + real-orderbook paper.** Not a calm high-WR bot.

Time×price underdog pockets ranked by **win-after-win**. After observe-win → **arm** → ladder levels **2…L**; **cycle_net = pocket − initial**.

| Path slice (fees in, order of magnitude) | |
|------------------------------------------|--|
| `5m_25_048` L≈7 | ~**+$2–2.4k** cycle sum |
| `5m_10_048` L=7→10 | ~**+$2k → +$11k** (tail-heavy) |
| Full research stack | **tens of k $** on paths that contain the long runs — **not** a steady drip |

**Real-orderbook paper run (live asks/depth/fees):**
- 68 trades · WR **45.6%** · volume 5 880 USDC · **Net +2 492 USDC · ROI +42.4%**
- Star signal **`5m_10_048`**: 20 trades, **70% WR**, **+2 986 PnL**
- Edge **survives real books very well**; profit concentrated in the early mid-ask underdog pocket.

Details: **[streak-ladder/](streak-ladder/)**.

---

## parasite — conveyor that copies traders (**experimental**)

Finds wallets in the trade stream, tests them on paper at our order book price, puts money only behind those that hold up, and drops them when they fade.

| Replay, 90 days, fees in, real prices only | Paper |
|--------------------------------------------|-------|
| $1000 → **$1171**, drawdown 17%, ~10 bets/day; without the best three traders **$926** | just started |

A profit is **not proven**: the 90% interval per bet includes zero. Paper only for now. Details: **[parasite/](parasite/)**.

---

## nobot — weather markets, private stations ahead of METAR (**experimental**)

Private Netatmo stations near airports see temperature changes earlier than official METAR. Forecast next METAR as last METAR + median station delta; if it has crossed a degree boundary by the tier margin with enough fresh stations, buy NO on that degree.

Tiers `CORE_TIERS=name:margin:min_stations`. Only `MONEY_TIER` can go live. Paper by default.

Details: **[nobot/](nobot/)**.

---

> Path and paper are **not** live guarantees. Prefer the narrowest core that still reprints on a fresh path slice. Real-orderbook runs above already show streak-ladder prints hard against live Polymarket books.
