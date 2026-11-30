"""Leader move-pair signals for streak ladder.

Each rule: at frac_t1, BTC move from window open in [m1_lo, m1_hi) (percent);
at frac_t2, move in [m2_lo, m2_hi); enter **leader** side at t2 if ask in [0.50, 0.95).

Moves are percent: 0.04 == +0.04%.
Base + top-5 neighbours from path grid (BTC 5m).
max_level = historical max consecutive wins on our path rebuild (set LADDER_MAX in env to override).
"""
from __future__ import annotations
from dataclasses import dataclass
from typing import Optional, Tuple


@dataclass(frozen=True)
class LeaderMoveSignal:
    name: str
    tf: int                 # minutes
    frac_t1: float
    frac_t2: float
    m1_lo: float            # BTC move % at t1
    m1_hi: float
    m2_lo: float            # BTC move % at t2
    m2_hi: float
    ask_lo: float = 0.50
    ask_hi: float = 0.95
    max_level: int = 20     # ladder 2..L; override via LADDER_MAX env


# Base (best t after multiple-testing) + 5 strongest neighbours
SIGNALS: tuple = (
    # BASE: 20% → 40%, move [0.01,0.04) → [0.04,0.10)
    LeaderMoveSignal("L5_20_40_0104_0410", 5, 0.20, 0.40, 0.01, 0.04, 0.04, 0.10, max_level=31),
    # neighbours
    LeaderMoveSignal("L5_20_45_0104_0410", 5, 0.20, 0.45, 0.01, 0.04, 0.04, 0.10, max_level=28),
    LeaderMoveSignal("L5_25_45_0104_0410", 5, 0.25, 0.45, 0.01, 0.04, 0.04, 0.10, max_level=25),
    LeaderMoveSignal("L5_25_40_0104_0410", 5, 0.25, 0.40, 0.01, 0.04, 0.04, 0.10, max_level=19),
    LeaderMoveSignal("L5_20_40_0105_0412", 5, 0.20, 0.40, 0.01, 0.05, 0.04, 0.12, max_level=25),
    LeaderMoveSignal("L5_20_40_0206_0512", 5, 0.20, 0.40, 0.02, 0.06, 0.05, 0.12, max_level=54),
)


def btc_move_pct(px_now: float, px_open: float) -> float:
    """Percent move from window open: 0.04 == +0.04%."""
    if px_open is None or px_open <= 0 or px_now is None:
        return float("nan")
    return (float(px_now) / float(px_open) - 1.0) * 100.0


def leader_side_ask(bid_up: float, ask_up: float) -> Optional[Tuple[str, float]]:
    """Leader = side with mid > 0.5; return (side, ask)."""
    if not (0.0 <= bid_up <= ask_up <= 1.0):
        return None
    mid = (bid_up + ask_up) / 2.0
    if abs(mid - 0.5) <= 1e-12:
        return None
    if mid > 0.5:
        return "Up", float(ask_up)
    return "Down", float(1.0 - bid_up)


def match_leader_move(
    rule: LeaderMoveSignal,
    *,
    frac: float,
    move_pct: float,
    bid_up: float,
    ask_up: float,
    t1_ok: bool,
) -> Optional[Tuple[str, float]]:
    """
    Call every second. Track t1_ok externally when frac crosses frac_t1 and move in band.
    Fire only near frac_t2 when t1_ok and m2 band + leader ask in [ask_lo, ask_hi).
    """
    if not t1_ok:
        return None
    # only fire in a thin band around t2 (one shot per window handled by caller)
    if abs(frac - rule.frac_t2) > 0.02:
        return None
    if not (rule.m2_lo <= move_pct < rule.m2_hi):
        return None
    la = leader_side_ask(bid_up, ask_up)
    if la is None:
        return None
    side, sa = la
    if sa + 1e-9 < rule.ask_lo or sa >= rule.ask_hi - 1e-9:
        return None
    return side, sa


def t1_condition(rule: LeaderMoveSignal, frac: float, move_pct: float) -> bool:
    """True if this tick is in the t1 observation band with move in range."""
    if abs(frac - rule.frac_t1) > 0.02:
        return False
    return rule.m1_lo <= move_pct < rule.m1_hi
