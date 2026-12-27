# mid50-ladder — BTC 5m mid-window underdog (`0.40–0.45`)

**Research / paper first. Not a live PnL promise.**

Single pocket with the most stable **WR − ask** edge on BTC 5m path archives:

| Rule | Path (full archive) |
|------|---------------------|
| frac **50%**, underdog ask **∈ [0.40, 0.45)** | n≈500+, WR≈49%, mean ask≈0.42, **edge ≈ +5…+10pp** |
| 4 time folds | all **> 0** |
| Bootstrap 90% CI on edge | roughly **[+3.5, +11]pp** |

Re-checked on 2026-12-27 after the winner correction in the archive (13 Oct – 19 Nov 2026): n = 501, WR 49.7%, mean ask 0.420, edge **+7.7pp** (90% interval +3.9 … +11.4), ROI per flat bet after exchange and builder fees **+12.8%**, all four time folds positive.

**Fresh slice that the rule was not picked on** (BTC 5m, 6–8 July 2026, before the TWAP switch): n = 70, WR 38.6%, edge **−3.7pp** (−13.6 … +6.2), ROI −13.8%. The sample is small and the market rules were different, but it does not confirm the pocket.

Neighbour ask `0.45–0.50` at the same frac is **flat/negative** — the pocket is local.

Optional strengthener (not required in default env): **sticky quotes** 0→50% (low path_range / path_std) raised edge further in-sample; choppy paths weakened it.

---

## Signal

1. BTC **5m** only.
2. At exactly **50% of the window** (one snapshot at second 150), take the **underdog** side.
3. Underdog **ask ∈ [0.40, 0.45)**, fixed in `SIGNALS` in the code.
4. **One signal per window**.
5. **Immediate arm** (`LADDER_WAIT_WIN=false`) — the measured edge is on the mid-window entry itself, not after-win filtering.

---

## Ladder

Same capital math as [streak-ladder](../streak-ladder/):

- Levels **2…L**, unit **$LADDER_UNIT** (default 5).
- Cycle **initial = unit × (L−1)** — only cash at risk from pocket for the cycle.
- Win: `bank → bank/ask`; at k-th consecutive win, level k closes into **pocket**.
- `LADDER_STAKE_CAP`: when the next stake would exceed it, the cycle is closed and a new one starts.
- Loss: open burns; **cycle_net = pocket − initial**.
- Default **L=5** → initial **$20** at unit $5; keeps series length modest vs unbounded martingale.

Tune:

```env
LADDER_UNIT=3
LADDER_MAX=5
LADDER_STAKE_CAP=48
MAX_OPEN_USD=200
```

---

## How to run

```bash
cd best-live-algos/mid50-ladder
cp mid50_ladder.env.example mid50_ladder.env
# PAPER=true
python mid50_ladder.py
```

Files:

| File | Role |
|------|------|
| `mid50_ladder.py` | live/paper bot (book WS + gamma resolve + FAK) |
| `ladder_lib.py` | ladder state + cycle_net |
| `mid50_ladder.env.example` | defaults |

---

## Risk

- Edge is **over price**, not a 70% WR underdog. After taker + builder fees expect **roughly +3…+7pp** if path edge holds.
- Ladder still has **−initial** holes on first-bet death; L and unit set the hole size.
- Path ≠ live; post-TWAP / regime shift can erase the mid-window gap.
- Do not raise L to chase tails without a stake cap.

**Verify on a fresh path slice and paper against real books before size.**
