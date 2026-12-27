"""Ladder staking library — cycle_net = pocket - initial."""
from __future__ import annotations
from dataclasses import dataclass, field
from typing import Dict, Optional
import json, os
from pathlib import Path


@dataclass
class CyclePnL:
    initial: float = 0.0
    pocket: float = 0.0
    open_lost: float = 0.0
    n_bets: int = 0
    n_wins: int = 0
    closed_levels: list = field(default_factory=list)

    @property
    def net(self) -> float:
        return self.pocket - self.initial


@dataclass
class LadderState:
    name: str
    max_level: int
    unit: float = 5.0
    armed: bool = False
    banks: Optional[Dict[int, float]] = None
    streak: int = 0
    cycle: Optional[CyclePnL] = None

    def targets(self):
        return list(range(2, self.max_level + 1))

    def initial_deploy(self) -> float:
        return self.unit * len(self.targets())

    def stake(self) -> float:
        if not self.armed:
            return 0.0
        if self.banks is None:
            return self.initial_deploy()
        return float(sum(self.banks.values()))

    def arm_immediate(self) -> None:
        self.armed = True

    def observe_win(self) -> None:
        if not self.armed:
            self.armed = True

    def on_resolved(self, won: bool, ask: float) -> dict:
        if not self.armed:
            return dict(event="not_armed", stake=0.0, cycle_net=0.0)
        if self.banks is None:
            self.banks = {k: self.unit for k in self.targets()}
            self.streak = 0
            self.cycle = CyclePnL(initial=self.initial_deploy())
        assert self.cycle is not None
        stake = float(sum(self.banks.values()))
        self.cycle.n_bets += 1
        ask = max(float(ask), 1e-9)
        if not won:
            self.cycle.open_lost = stake
            net = self.cycle.net
            info = dict(
                event="loss_reset",
                stake=stake,
                pocket=self.cycle.pocket,
                initial=self.cycle.initial,
                cycle_net=net,
                closed=list(self.cycle.closed_levels),
                streak=self.streak,
            )
            self.banks = None
            self.streak = 0
            self.cycle = None
            self.armed = False
            return info
        self.cycle.n_wins += 1
        self.streak += 1
        new_banks: Dict[int, float] = {}
        closed_now = []
        for k, b in self.banks.items():
            payout = b / ask
            if self.streak >= k:
                self.cycle.pocket += payout
                self.cycle.closed_levels.append(k)
                closed_now.append(dict(level=k, payout=round(payout, 4)))
            else:
                new_banks[k] = payout
        self.banks = new_banks if new_banks else None
        all_done = self.banks is None
        net = self.cycle.pocket - self.cycle.initial
        info = dict(
            event="win_all_closed" if all_done else "win",
            stake=stake,
            pocket=round(self.cycle.pocket, 4),
            initial=self.cycle.initial,
            cycle_net=round(net, 4),
            closed_now=closed_now,
            closed=list(self.cycle.closed_levels),
            streak=self.streak,
            next_stake=round(float(sum(self.banks.values())), 4) if self.banks else 0.0,
        )
        if all_done:
            self.banks = None
            self.streak = 0
            self.cycle = None
            self.armed = False
        return info

    def cash_out(self) -> dict:
        """Close cycle: bank remaining open levels into pocket without a bet; reset."""
        if not self.armed or self.cycle is None:
            self.armed = False
            self.banks = None
            self.streak = 0
            self.cycle = None
            return dict(event="cash_out_idle", stake=0.0, cycle_net=0.0, pocket=0.0, initial=0.0, streak=0)
        if self.banks:
            for k, b in list(self.banks.items()):
                self.cycle.pocket += float(b)
                self.cycle.closed_levels.append(k)
            self.banks = None
        net = self.cycle.pocket - self.cycle.initial
        info = dict(event="cash_out", stake=0.0, pocket=round(self.cycle.pocket, 4),
                    initial=self.cycle.initial, cycle_net=round(net, 4),
                    closed=list(self.cycle.closed_levels), streak=self.streak)
        self.banks = None
        self.streak = 0
        self.cycle = None
        self.armed = False
        return info


class LadderBook:
    def __init__(self, path: str, unit: float, levels: Dict[str, int]):
        self.path = Path(path)
        self.unit = unit
        self.ladders: Dict[str, LadderState] = {
            name: LadderState(name, max(2, int(ml)), unit) for name, ml in levels.items()
        }
        self.load()

    def load(self) -> None:
        if not self.path.exists():
            return
        try:
            raw = json.loads(self.path.read_text())
            for name, st in raw.items():
                if name not in self.ladders:
                    continue
                L = self.ladders[name]
                L.armed = bool(st.get("armed", False))
                L.streak = int(st.get("streak", 0))
                b = st.get("banks")
                L.banks = {int(k): float(v) for k, v in b.items()} if b else None
                c = st.get("cycle")
                if c:
                    L.cycle = CyclePnL(
                        initial=float(c.get("initial", 0)),
                        pocket=float(c.get("pocket", 0)),
                        open_lost=float(c.get("open_lost", 0)),
                        n_bets=int(c.get("n_bets", 0)),
                        n_wins=int(c.get("n_wins", 0)),
                        closed_levels=list(c.get("closed_levels", [])),
                    )
        except Exception:
            pass

    def save(self) -> None:
        data = {}
        for name, L in self.ladders.items():
            data[name] = dict(
                armed=L.armed,
                streak=L.streak,
                max_level=L.max_level,
                unit=L.unit,
                banks={str(k): v for k, v in L.banks.items()} if L.banks else None,
                cycle=None
                if L.cycle is None
                else dict(
                    initial=L.cycle.initial,
                    pocket=L.cycle.pocket,
                    open_lost=L.cycle.open_lost,
                    n_bets=L.cycle.n_bets,
                    n_wins=L.cycle.n_wins,
                    closed_levels=L.cycle.closed_levels,
                    net=L.cycle.net,
                ),
            )
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2))
        os.replace(tmp, self.path)

    def stake(self, signal: str) -> float:
        L = self.ladders.get(signal)
        return L.stake() if L else 0.0

    def is_armed(self, signal: str) -> bool:
        L = self.ladders.get(signal)
        return bool(L and L.armed)

    def arm(self, signal: str) -> None:
        L = self.ladders.get(signal)
        if L:
            L.arm_immediate()
            self.save()

    def observe(self, signal: str, won: bool) -> None:
        L = self.ladders.get(signal)
        if L and won:
            L.observe_win()
            self.save()

    def resolve(self, signal: str, won: bool, ask: float) -> dict:
        info = self.ladders[signal].on_resolved(won, ask)
        self.save()
        return info

    def cash_out(self, signal: str) -> dict:
        L = self.ladders.get(signal)
        if not L:
            return dict(event="cash_out_missing", cycle_net=0.0)
        info = L.cash_out()
        self.save()
        return info

    def line(self) -> str:
        return " | ".join(
            f"{n}:{'ARM' if L.armed else '—'} L2..{L.max_level} ${L.stake():.0f}"
            for n, L in self.ladders.items()
        )
