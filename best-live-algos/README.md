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

## leader-path — leader + Binance path ladder (**boost / risk-takers**)

**Path paper / mental experiment + real-orderbook paper.** Ladder **capital stack** on a **leader path** filter (BTC move in bp toward the Polymarket leader at 20%→40% of the 5m window).

| Path (BASE fixed stake) | Ladder (unit $5, L→hist max, order of magnitude) |
|-------------------------|--------------------------------------------------|
| n≈418, WR≈**91%**, ask≈0.84, ROI≈**+6%** after fees; 1stL%≈9–15%; ~12/day | no-cap path nets **~$16–26k**, maxDD **~$2–2.5k**; with stake_cap $500 ~**+$8–9k** / DD ~$1.2k |

**Real-orderbook paper run (live asks/depth/fees):**
- 31 trades · WR **96.8%** (30W/1L) · volume 34 880 USDC · **Net +2 754 USDC · ROI +7.9%**
- Almost all variants **100% WR**; main profit from `20_40_w` (+2 474) and `25_45` (+1 051)
- One large loss on `20_40_w2` is the only real drawdown
- **Extremely clean on real books** — edge holds.

Details: **[leader-path/](leader-path/)**.

---

> Path and paper are **not** live guarantees. Prefer the narrowest core that still reprints on a fresh path slice. Real-orderbook runs above already show the two ladder families print hard against live Polymarket books.
