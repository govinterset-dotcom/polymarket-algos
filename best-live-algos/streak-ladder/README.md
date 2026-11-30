# streak-ladder — win-streak underdog ladder (for risk-takers)

**Paper / historical path study + real-orderbook paper runs. Not live PnL. Run the numbers yourself.**

This one is for people who want a **hard capital boost** if a long underdog win-run shows up — not for “always green, tiny crumbs” mode.

Idea in one line: **survive the first legs, ride the series, bank closed ladder levels**. Points were chosen on the **time × price** grid by **win-after-win** structure (two tops: excess P(W|W)−WR and P(W|W)>½), not by a single static WR rank.

---

## Real-orderbook paper run (live asks / depth / fees)

Paper trading against **real Polymarket order books** (not pure historical path replay). Fills use live ask + depth, taker + builder fees applied.

| Metric | Result |
|--------|--------|
| Trades | **68** |
| Winrate | **45.6%** (31W / 37L) |
| Volume | 5 880 USDC |
| Fees | ~276 USDC |
| **Net PnL** | **+2 492 USDC** |
| **ROI on volume** | **+42.4%** |

**Best signal on real books:**

| Signal | Trades | WR | PnL | Volume |
|--------|--------|-----|-----|--------|
| **5m_10_048** | 20 | **70%** | **+2 986** | 4 365 |
| 5m_25_046 | 10 | 40% | −12 | 215 |
| 5m_25_048 | 8 | 37.5% | −168 | 435 |
| other point signals | — | mixed | small − / flat | — |

**Takeaway:** On real order books the edge **holds and is strong**. The majority of profit is concentrated in the early mid-ask underdog pocket `5m_10_048`. Other signals are secondary / noise on this sample. Effect is real — not just a path-replay artifact.

---

## What it does

1. **Underdog only** (ask < 0.5), BTC 5m/15m pockets at fixed **fraction of the window × ask bin**.
2. **After a win is observed** (no stake) → **arm**.
3. **Ladder levels 2…L**: each level starts at `$LADDER_UNIT` (default **$5**). First stake of a cycle = **unit × (L−1)** — that is the **only** cash risked from the pocket for the cycle.
4. On each win: full compound `bank → bank / ask`. At the **k-th** consecutive win, level **k** **closes** into **pocket**.
5. On loss: open banks burn; **cycle_net = pocket − initial**. Max cycle loss = **initial** (first-bet wipe). By wins 2–3, closed levels often already cover init on mid-ask underdogs.
6. Goal: **live long enough to harvest a long run** (history showed underdog max runs **8 / 12 / 16** in the best mid-ask pockets).

---

## Signal tops (path research)

Two overlapping rankings on historical BTC path / gamma-style underdog sequences:

| Rank focus | Example pockets | Why |
|------------|-----------------|-----|
| **P(W\|W) − WR** (sticky vs base WR) | `5m @50% / 0.40–0.44`, `5m @10% / 0.48–0.50`, `5m @25% / 0.28–0.30`, … | Continuation above Bernoulli(WR) |
| **P(W\|W) > 50%** + volume | `5m @25% / 0.48–0.50`, `5m @50% / 0.38–0.40`, … | First ladder bet less often dies |

**Strongest long-run / frequency blend on our dumps:**

| Signal | Role | Hist. max run (order) | Notes |
|--------|------|------------------------|--------|
| **5m_25_048** | frac 0.25, ask 0.48–0.50 | **~8** | Best balance: high PWW, lower first-bet death rate |
| **5m_10_048** | frac 0.10, ask 0.48–0.50 | **~16** | More cycles; longer tail; more first-bet L% |
| **5m_50_042** | frac 0.50, ask 0.42–0.44 | **~12** | Huge paper boost if the rare tail is caught |

Default env ships a **wider stack** of both tops so you can **slice and disable** in `ALLOWED_SIGNALS` / `LADDER_MAX`.

---

## Backtest (our datasets only — paper accounting)

Fee model in sims: taker ≈ `0.07 × p × (1−p)` per $ + ~1% builder. **After-win ladder**, **cycle_net = pocket − initial**, then subtract fees.

**Illustrative path results (order of magnitude on our BTC trajectory / underdog grids):**

| Slice | L (2…L) | init @ $5/unit | After-fee cycle sum (order) |
|-------|---------|----------------|------------------------------|
| **5m_25_048** alone | **7** (peak) | $30 | **~+$2.0k … +$2.4k** |
| **5m_10_048** alone | 7 → 10 | $30 → $45 | **~+$2k → +$11k** (upper end heavily tail-driven) |
| **5m_50_042** alone | high L | $45+ | **very large +** on dumps that contain the long run; **without that run, ordinary** |
| **Full multi-signal stack** (research config) | per-signal L | mixed | **tens of k $** after fees on the same historical paths — **dominated by rare long series** |

**Optimal L is not “max ever seen”:**

- On **5m_25_048**, after-fee curve **peaks near L = 7**; higher L adds fee drag and open mass without enough extra closed levels.
- On **5m_10_048** / **5m_50_042**, higher L keeps “winning” in-sample because of **one** extreme run — treat **L = 7** as a sane default, **8–10** as aggressive.

**First-bet loss rate** (after arm, first ladder stake loses) on path:

| Pocket | ≈ first-bet L% | Reach streak ≥2 |
|--------|----------------|-----------------|
| 5m_25_048 | **~40%** | **~38%** |
| 5m_10_048 | **~55%** | **~21%** |
| cheap underdogs (e.g. 0.28) | **~70%** | ~6% |

So the real bleed is **many −init cycles**, not “failed to reach length 16”. Sticky mid-ask underdogs exist to cut that bleed; the boost is still **asymmetric and path-dependent**.

> **Mental experiment.** Recompute on [datasets/](../../datasets/). Change L, unit, and whitelist. Do **not** treat the big dollar figures as a live promise — they are **paper path replays** where a long series compounds hard. Real-orderbook paper (above) already shows the same signals can print hard on live books.

---

## How to run

```bash
cd best-live-algos/streak-ladder
cp ladder_bot.env.example ladder_bot.env
# PAPER=true
# drop ladder_bot.py next to ladder_lib.py (full CLOB bot) or wire LadderBook into your stack
python ladder_bot.py   # or your integration entrypoint
```

Core library: **`ladder_lib.py`** (`LadderBook`: observe → arm → stake → resolve, `cycle_net`).

Suggested tight env for a boost-oriented but less suicidal cut:

```env
ALLOWED_SIGNALS=5m_25_048,5m_10_048
LADDER_MAX=5m_25_048:7,5m_10_048:7
LADDER_UNIT=5
```

---

## Risk (read this)

- **Variance is the product.** One long mid-ask series can dominate the whole backtest; many first-bet losses dominate a quiet week.
- **After-win** means you skip cold entries — you still need the **next** signal after a win; cycles are fewer than raw pocket hits.
- **Not** a high-WR “crumb” bot (see mojo). This is **for risk-takers** who accept −init streaks to hunt **max underdog runs**.
- Live fill, latency, and regime shift can delete the path edge. **Verify on your own slice.**

---

## Files

| File | Role |
|------|------|
| `ladder_lib.py` | Ladder state + correct cycle capital math |
| `ladder_bot.env.example` | Paper defaults, L map, fees |
| `README.md` | This note |

Full live/paper bot binary may live beside these files in your deployment; attribution and LICENSE follow the repo root.
