# leader-ladder — BTC leader move-pair + streak ladder (for risk-takers)

**Paper / historical path study. Recompute yourself. Not live PnL.**

Same **ladder capital math** as [streak-ladder](../streak-ladder/) (`cycle_net = pocket − initial`, levels 2…L @ `$LADDER_UNIT`), but signals are **leader** pockets driven by a **two-point BTC move path**, not underdog ask bins.

---

## Idea

1. At **frac t1** of a 5m window, BTC has already moved **with the eventual leader** by a small band (e.g. **+0.01%…+0.04%** from window open).
2. At **frac t2**, the move has **extended** (e.g. **+0.04%…+0.10%**) and the **leader ask** is still in **0.50–0.95**.
3. Enter **leader**. High path WR (~85–91%) → **first ladder bet dies only ~9–15%** of cycles (vs 40–60% on underdog streaks).
4. Ladder compounds open levels; closed levels go to **pocket**. Goal: **ride long leader runs** (hist. max consecutive wins on path rebuild: **19…54** depending on neighbour).

Unlike underdog mid-ask series, each win only pays ~**(1/ask − 1)** after fees (~+15–20% per step at ask~0.84), so the boost is **smoother** and **drawdowns much smaller** — but still path-dependent.

---

## Signals (base + top-5 neighbours)

Moves in **percent** (0.04 = +0.04%). Entry at **t2** on **leader** ask ∈ [0.50, 0.95).

| Name | t1 → t2 | move t1 | move t2 | Hist max run* | Default L |
|------|---------|---------|---------|---------------|-----------|
| **L5_20_40_0104_0410** (BASE) | 20% → 40% | [0.01, 0.04) | [0.04, 0.10) | **31** | **31** |
| L5_20_45_0104_0410 | 20% → 45% | [0.01, 0.04) | [0.04, 0.10) | **28** | 28 |
| L5_25_45_0104_0410 | 25% → 45% | [0.01, 0.04) | [0.04, 0.10) | **25** | 25 |
| L5_25_40_0104_0410 | 25% → 40% | [0.01, 0.04) | [0.04, 0.10) | **19** | 19 |
| L5_20_40_0105_0412 | 20% → 40% | [0.01, 0.05) | [0.04, 0.12) | **25** | 25 |
| L5_20_40_0206_0512 | 20% → 40% | [0.02, 0.06) | [0.05, 0.12) | **54** | 54 |

\*Max consecutive wins on chronological signal sequence from BTC 5m path × Binance seconds rebuild (same repo datasets). Use `LADDER_MAX` to override; `LADDER_MAX_CAP=60` allows these lengths.

**Research path (author grid, n≈418 on BASE):** WR≈90.9% @ ask≈0.84, edge≈+6.7pp, ROI≈+6.2% (t≈3.5). Halves still green but weaker in the second half. Neighbours ROI roughly +2…+5%.

**Ladder on BASE sequence (no after-win wait, fees in, unit $5):**

| L | cycles | net (order) | maxDD | first-bet L% |
|---|--------|-------------|-------|----------------|
| 2 | ~219 | ~+$140 | ~21 | ~9% |
| 4 | ~119 | ~+$358 | ~56 | ~9% |
| 6 | ~89 | ~+$561 | ~83 | ~11% |
| 8 | ~71 | ~+$1.0k | ~107 | ~13% |
| 10 | ~65 | ~+$1.1k | ~185 | ~15% |

Both time halves positive; net without top-3 cycles still positive at moderate L. **This is paper path — verify on a fresh slice.**

---

## Ladder rules (same as streak-ladder)

- Levels **2…L**, each starts at `$LADDER_UNIT` (default **$5**).
- **init** of a cycle = `unit × (L − 1)` — max cash burned if the **first** ladder bet loses.
- Win: each open bank `× 1/ask`; when streak hits level **k**, that bank closes into **pocket**.
- Loss: open banks burn; **cycle_net = pocket − initial**.
- **AFTER_WIN_ONLY=false** for this family: path edge is on the **raw sequence**; first-bet loss rate is already low. (Underdog streak-ladder used after-win to skip cold entries.)

---

## Files

| File | Role |
|------|------|
| `leader_signals.py` | Signal table + match helpers (move % + leader ask) |
| `ladder_lib.py` | Ladder state / `cycle_net` |
| `leader_ladder.env.example` | Defaults, L map to hist max runs |
| `README.md` | This note |
| `INTEGRATE.md` | How to wire into the CLOB loop |

Wire `leader_signals.SIGNALS` into your CLOB bot the same way underdog point signals were wired: track window open BTC price, at t1 set a flag if move band hits, at t2 if flag + m2 band + leader ask → `LadderBook.stake` / resolve.

`SIGNAL_MAX_PX` must be **≥ ~0.95** (leaders are not underdogs).

---

## Risk

- Selected **in-sample** after a large grid; second-half path is weaker — expect **real edge closer to +2…+4% ROI** fixed stake if anything remains.
- Very high **L** (30–50) means large **init** ($5×(L−1)). Prefer starting with **L=8–12** live paper even if hist max is 54; raise only if first-bet L% stays <15% out of sample.
- Needs **Binance (or equivalent) second stream** aligned to window open — pure book path is not enough.

**Mental experiment for risk-takers:** same ladder, much lower first-bet death rate than underdog streaks, long hist runs. Recompute on [datasets/](../../datasets/) before any live size.
