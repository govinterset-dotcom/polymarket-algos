# leader-path — BTC 5m **leader + Binance path** ladder (**boost / for risk-takers**)

**Historical path study + mental experiment. Not live PnL. Recompute on your slice.**

Same **ladder stacking** idea as [streak-ladder](../streak-ladder/), but the **entry is a leader path filter** on Binance move (bp), not underdog time×price pockets. Oriented at **capital boost** when a long leader win-run appears — high base WR, still path-dependent tail.

---

## Signal (BASE + neighbours)

BTC **5m**, **leader** side (ask ∈ **[0.50, 0.95)** at entry):

| Name | t1 → t2 | Move toward leader (bp) | Hist. max run (order) |
|------|---------|---------------------------|------------------------|
| **5m_L_path_20_40** BASE | 20% → 40% | [1, 4) → [4, 10) | **~71** (author grid) / long tail |
| 5m_L_path_20_45 | 20% → 45% | [1, 4) → [4, 10) | ~28 |
| 5m_L_path_25_45 | 25% → 45% | [1, 4) → [4, 10) | ~25 |
| 5m_L_path_25_40 | 25% → 40% | [1, 4) → [4, 10) | ~19 |
| 5m_L_path_20_40_w | 20% → 40% | [1, 5) → [4, 12) | ~25 |
| 5m_L_path_20_40_w2 | 20% → 40% | [2, 6) → [5, 12) | ~54 |

1 bp = 0.01% BTC move from window open **toward the Polymarket leader**. Entry on **t2** by taker ask.

---

## Ladder (same capital math as streak-ladder)

1. Default **`LADDER_WAIT_WIN=false`** — arm **immediately** on signal (leader first-bet death is low on path; waiting cuts series starts).
2. Levels **2…L**, unit **$5**; cycle **init = unit × (L−1)** (only cash risked from pocket for the cycle).
3. Win: `bank → bank / ask`; at **k-th** consecutive win, level **k** closes into **pocket**.
4. Loss: open burns; **cycle_net = pocket − initial**. Max cycle loss = **initial**.
5. Optional **`LADDER_STAKE_CAP`**: next stake above cap → cash-out to pocket (off = `0`).

Goal: **ride a long leader series** and bank closed levels. Path max runs on this filter were **far longer** than typical underdog pockets (tens of wins).

---

## Backtest (our path dumps only — paper accounting)

Fee model in sims: taker ≈ `0.07 × p × (1−p)` per $ + ~1% builder-class drag where applied.

### Fixed stake (BASE, every signal fire)

| Metric | Path order of magnitude |
|--------|-------------------------|
| n | **~418** (~13.10–15.11 class window) |
| WR | **~90.9%** |
| mean ask | **~0.84** |
| edge (WR − ask) | **~+6–7 pp** |
| ROI after fees | **~+6%** |
| Time / day folds | both halves **> 0** (second half weaker) |
| First-bet L% | **~9–15%** (vs ~40–60% on underdog ladders) |
| Frequency | **~12 BASE fires / day**; full 6-signal stack **~15–25 unique windows / day** (neighbours overlap) |

Neighbours: similar high-WR / lower n; fixed-stake ROI roughly **+2…+5%** on the same dump family.

### Ladder (BASE, L up to hist max, unit = $5)

| Setup | net (order) | maxDD (order) | notes |
|-------|-------------|-----------------|-------|
| L=71, unit $5, stake_cap $500 | ~**+$8–9k** | ~**$1.2k** | controlled next-stake |
| L=71, unit $5, cap $1000 | ~**+$16k** | ~**$2.3k** | |
| L=71, unit $5, **no cap** | ~**+$26k** | ~**$2.3k** | full tail; path-dependent |
| unit $1–2, moderate cap | lower net, **higher net/DD** | smaller holes | safer paper sizing |

Without top-3 cycles, path nets stayed **strongly positive** on the same sims. **Second half of the sample is softer** — treat live edge closer to **+2…+4%** fixed-stake until out-of-sample reprints.

**Stack of 6:** more fires, correlated windows (often 2 neighbours same 5m). Not 6× independent BASE net. Init risk scales with how many fire together (BASE init **$350** at L=71 / unit $5).

---

## How this differs from streak-ladder / mojo

| | **leader-path** | streak-ladder | mojo |
|--|-----------------|---------------|------|
| Side | **Leader** + Binance **path bp** | Underdog time×price | Leader ask ≥ 0.95 @ 25% |
| Arm | **Immediate** (default) | After observed win | Single shot |
| WR / 1stL | ~91% / ~10% | lower WR / high 1stL% | ~99% crumbs |
| Boost mechanism | Long **leader** run × ladder | Long **underdog** run × ladder | No ladder |

---

## Files

Bot binary is **not** shipped here by default — drop your `leader_path_bot.py` + `ladder_lib.py` (or wire from streak-ladder lib) yourself.

| File | Role |
|------|------|
| `leader_path.env.example` | PAPER defaults, BASE+5 neighbours, L caps, `LADDER_WAIT_WIN=false`, `SIGNAL_MAX_PX=0.95` |
| `README.md` | this note |

Suggested run layout:

```bash
cd best-live-algos/leader-path
cp leader_path.env.example leader_path.env
# add leader_path_bot.py + ladder_lib.py
python leader_path_bot.py
```

Log should show **`signals=6`**, path lines `20% mv→L [1,4) bp → 40% …`, **price cap 0.95**, **immediate** arm.

---

## Risk (read this)

- **Path ≠ live.** Sample edge softens in the second half; OOS can be thinner.
- Moment holes ≈ **−init** on first-bet death (**~$350** at unit $5 / L=71); multi-signal windows can open **$500–900+**.
- Path maxDD on aggressive no-cap unit-$5 runs ≈ **~$2–2.5k** on that dump — not a smooth equity curve.
- Neighbours correlate; disable via `ALLOWED_SIGNALS` / `LADDER_MAX` if you want BASE-only.

**For risk-takers who want a boost-shaped payoff if leader path series appear — verify on a fresh path slice before size.**
