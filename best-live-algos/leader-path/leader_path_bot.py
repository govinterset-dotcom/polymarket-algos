"""
leader_path_bot.py — лестница на сигнале «лидер + путь Binance» (paper/live).

Сигнал 5m_L_path_20_40 (BTC 5m):
  • 20% окна: лидер L, BTC move к лидеру в [PATH_MV1_LO, PATH_MV1_HI) bp
  • 40% окна: тот же лидер, move [PATH_MV2_LO, PATH_MV2_HI) bp, ask [0.50, 0.95)
  • вход по ask на 40% окна
Лестница:
  1) LADDER_WAIT_WIN=false → arm сразу; true → после observe win
  2) уровни 2..L, unit*(L-1) = init
  3) win: bank/ask; level k closes to pocket
  4) loss: open burns; cycle_net = pocket - initial
  5) LADDER_STAKE_CAP: next stake > cap → cash_out
  6) PAPER=true / false = CLOB
Файлы: leader_path_bot.py + ladder_lib.py + leader_path.env

Файлы: ladder_bot.py + ladder_lib.py + ladder_bot.env
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import sys
import threading
import time
from dataclasses import dataclass, field
try:
    from ladder_lib import LadderBook
except ImportError:
    from pathlib import Path as _P
    import sys as _sys
    _sys.path.insert(0, str(_P(__file__).resolve().parent))
    from ladder_lib import LadderBook

from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import requests
import websockets

ENV_FILE_USED = ""


def _load_env_file() -> None:
    global ENV_FILE_USED
    explicit = os.environ.get("ENV_FILE", "").strip()
    here = Path(sys.argv[0]).resolve().parent if sys.argv and sys.argv[0] else Path.cwd()
    stem = Path(sys.argv[0]).stem if sys.argv and sys.argv[0] else "streak_chain"
    cands = [Path(explicit)] if explicit else [
        here / "leader_path.env", here / "leader_path_bot.env", here / f"{stem}.env",
        here / "ladder_bot.env", here / ".env",
        Path.cwd() / "leader_path.env", Path.cwd() / f"{stem}.env", Path.cwd() / ".env"]
    for p in cands:
        try:
            if not p.is_file():
                continue
        except OSError:
            continue
        for raw in p.read_text().splitlines():
            line = raw.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            if line.lower().startswith("export "):
                line = line[7:].strip()
            k, v = line.split("=", 1)
            k, v = k.strip(), v.strip()
            if v[:1] in ("'", '"') and v[-1:] == v[:1] and len(v) >= 2:
                v = v[1:-1]
            else:
                cut = v.find(" #")
                if cut >= 0:
                    v = v[:cut].rstrip()
                if v.startswith("#"):
                    v = ""
            os.environ[k] = v
        ENV_FILE_USED = str(p)
        return
    if explicit:
        raise SystemExit(f"ENV_FILE={explicit} не найден")


_load_env_file()


def _env(k: str, d: str = "") -> str:
    return os.environ.get(k, d).strip()


def _f(k: str, d: float) -> float:
    v = _env(k)
    return float(v) if v else d


def _i(k: str, d: int) -> int:
    v = _env(k)
    return int(float(v)) if v else d


def _b(k: str, d: bool) -> bool:
    v = _env(k).lower()
    return d if not v else v in ("1", "true", "yes", "on")



class Cfg:
    PAPER = _b("PAPER", True)
    PK = _env("PK")
    FUNDER = _env("FUNDER")
    SIGNATURE_TYPE = _i("SIGNATURE_TYPE", -1)
    API_KEY = _env("CLOB_API_KEY")
    API_SECRET = _env("CLOB_API_SECRET")
    API_PASSPHRASE = _env("CLOB_API_PASSPHRASE")
    HOST = _env("CLOB_HOST", "https://clob.polymarket.com")
    CHAIN_ID = _i("CHAIN_ID", 137)
    GAMMA = _env("GAMMA_HOST", "https://gamma-api.polymarket.com")
    WS_URL = _env("WS_URL", "wss://ws-subscriptions-clob.polymarket.com/ws/market")

    ASSETS = [a.strip().lower() for a in _env("ASSETS", "btc").split(",") if a.strip()]
    TFS = [int(x) for x in _env("TFS", "5,15").split(",") if x.strip()]

    # PAPER — единственный переключатель: true=бумага, false=реальные ордера.
    # Отдельный флаг активации сигналов убран: режим задаёт только PAPER.
    SIGNAL_MAX_PX = _f("SIGNAL_MAX_PX", 0.99)  # дополнительный общий потолок цены
    # Старые настройки comeback ниже сохранены для совместимости с env-файлами,
    # но больше не участвуют в выборе сигнала.
    MIN_LOW = _f("MIN_LOW", 0.10)          # сторона в окне была <= (mid)
    ENTRY_LO = _f("ENTRY_LO", 0.85)        # коридор аска
    ENTRY_HI = _f("ENTRY_HI", 0.88)        # он же потолок цены тейкера
    FRAC_MIN = _f("FRAC_MIN", 0.80)        # ядро: первое попадание в коридор не раньше этой доли окна (всегда)
    # Токсичная зона frac: сигналы с FRAC_TOXIC_LO <= frac < FRAC_TOXIC_HI пропускаются. 0 = выкл.
    FRAC_TOXIC_LO = _f("FRAC_TOXIC_LO", 0.0)
    FRAC_TOXIC_HI = _f("FRAC_TOXIC_HI", 0.0)
    # Устаревший early/late: только после FRAC_MIN. 0 = выкл. Лучше FRAC_TOXIC_*.
    FRAC_EARLY_MAX = _f("FRAC_EARLY_MAX", 0.0)
    FRAC_LATE_MIN = _f("FRAC_LATE_MIN", 0.0)
    ENTRY_MIN_ASK = _f("ENTRY_MIN_ASK", 0.0)  # отсечка: аск при первом попадании в коридор не ниже (0 = выкл)
    MAX_SPREAD = _f("MAX_SPREAD", 0.05)    # mid считается только при спреде <= (как в анализе)
    JOIN_MAX_S = _f("JOIN_MAX_S", 15.0)    # бот подключился к окну позже — окно не торгуем (минимум неизвестен)
    END_GUARD_S = _f("END_GUARD_S", 2.0)   # не входить позже чем за столько секунд до конца
    ONE_SIDE_ONLY = _b("ONE_SIDE_ONLY", True)  # legacy; новое ядро всегда ограничивает одну сделку на окно

    # объём
    DEPOSIT = _f("DEPOSIT", 100.0)
    STAKE_PCT = _f("STAKE_PCT", 4.0)
    MIN_SHARES = _f("MIN_SHARES", 5.0)     # минимум площадки
    MIN_USDC = _f("MIN_USDC", 1.0)
    COMPOUND = _b("COMPOUND", True)        # депозит = DEPOSIT + итог закрытых сделок журнала
    COMPOUND_FROM = _env("COMPOUND_FROM", "")  # unix или 2026-10-29T12:00 (UTC); пусто = весь журнал
    FEE_RATE = _f("FEE_RATE", 0.07)        # комиссия тейкера: rate × p × (1−p) на долю
    BUILDER_FEE = _f("BUILDER_FEE", 0.01)  # builder-комиссия: доля от суммы покупки (usdc), сверх комиссии биржи; 0 = выкл

    # цепочка ставок «старт + прибыль» (на каждый сигнал своя)
    CHAIN_START = _f("CHAIN_START", 5.0)           # ставка после сброса, $
    CHAIN_CAP = _f("CHAIN_CAP", 250.0)             # потолок ставки по умолчанию, $
    CHAIN_CAPS = _env("CHAIN_CAPS", "5m_ud_75_020_025:100,5m_ud_50_040_045:150,5m_ud_50_025_030:150,15m_ud_50_015_020:100,15m_ud_50_030_035:80,15m_ud_10_045_050:120")  # name:cap,...
    CHAIN_STATE = _env("CHAIN_STATE", "streak_chain_state.json")
    CHAIN_PENDING_START = _b("CHAIN_PENDING_START", True)   # у цепочки есть неразрешённая позиция → ставка CHAIN_START
    MAX_OPEN_USD = _f("MAX_OPEN_USD", 2000.0)      # потолок суммы открытых (неразрешённых) позиций, $; 0 = выкл
    DAY_STOP_USD = _f("DAY_STOP_USD", 0.0)         # стоп: P&L за текущие сутки UTC <= −значение → новые входы не берём; 0 = выкл

    # исполнение
    CAP_PX = _f("CAP_PX", 0.90)            # legacy потолок старого ядра; новые правила используют SIGNAL_MAX_PX
    SKIP_TX_RESOLVE = _b("SKIP_TX_RESOLVE", False)   # не ждать хеши транзакций после POST (поллинг trades в библиотеке, шаг 0.25 с)
    PRESIGN = _b("PRESIGN", False)         # legacy: presign старого comeback отключён
    PRESIGN_ASK = _f("PRESIGN_ASK", 0.70)  # подписывать, когда аск стороны >= и минимум уже был <= MIN_LOW
    PRESIGN_FRAC = _f("PRESIGN_FRAC", 0.70)  # и прошло не меньше этой доли окна
    FILL_TIMEOUT_S = _f("FILL_TIMEOUT_S", 6.0)   # повторять FAK, пока аск <= CAP_PX
    # подтверждение входа: после сигнала ждать CONFIRM_DELAY_S с и входить, только если бид стороны на этот момент
    # >= CONFIRM_MIN_BID и аск <= CONFIRM_MAX_ASK; иначе skip (no_confirm_bid / no_confirm_ask). 0 = выкл
    CONFIRM_DELAY_S = _f("CONFIRM_DELAY_S", 0.0)
    CONFIRM_MIN_BID = _f("CONFIRM_MIN_BID", 0.84)
    CONFIRM_MAX_ASK = _f("CONFIRM_MAX_ASK", 0.95)
    RETRY_S = _f("RETRY_S", 0.4)

    RESOLVE_BY_BOOK = _b("RESOLVE_BY_BOOK", True)
    BOOK_WIN_PX = _f("BOOK_WIN_PX", 0.99)  # бид победителя >= ... все последние BOOK_HOLD_S секунд окна
    BOOK_HOLD_S = _f("BOOK_HOLD_S", 3.0)
    RESOLVE_DELAY_S = _f("RESOLVE_DELAY_S", 60.0)
    RESOLVE_TIMEOUT_S = _f("RESOLVE_TIMEOUT_S", 8 * 3600.0)
    WS_STALE_S = _f("WS_STALE_S", 30.0)
    # фильтр чистки (проходит, если выполнено ХОТЯ БЫ ОДНО; 0 = условие выкл; оба 0 = фильтра нет):
    #  • |BTC − открытие окна| > MIN_DIST_BP (Binance; DIST_SRC=minute — закрытие последней закрытой минуты,
    #    как в анализе; live — последняя сделка)
    #  • отскок: от последнего mid стороны <= MIN_LOW до входа <= FAST_REC_S секунд
    # история 5m 13–27.10: 80 сигналов, WR 98.8% (без фильтра 96%), ROI +13.6%
    MIN_DIST_BP = _f("MIN_DIST_BP", 0.0)
    FAST_REC_S = _f("FAST_REC_S", 0.0)
    DIST_SRC = _env("DIST_SRC", "minute").lower()
    FILTER_LOG_ONLY = _b("FILTER_LOG_ONLY", False)   # true — брать все сигналы, фильтр только пишется в журнал
    # Quote filter (Binance residual): z_fav < Z_FAV_MAX сохраняет ~62% run≥4 при keep~74% на топ-8.
    # z_fav>0 (спот уже за underdog) на серийном ядре серии режет — по умолчанию только z_fav < 0.
    USE_Z_FAV = _b("USE_Z_FAV", False)
    # Вход только если последняя сделка/наблюдение этого сигнала — победа (кластерный режим).
    # Первая победа «вооружает» цепочку без ставки; дальше compound до лосса, затем снова ждать win.
    AFTER_WIN_ONLY = _b("AFTER_WIN_ONLY", True)
    STAKE_MODE = _env("STAKE_MODE", "ladder")
    LADDER_UNIT = _f("LADDER_UNIT", 5.0)
    LADDER_STATE = _env("LADDER_STATE", "ladder_state.json")
    LADDER_MAX_CAP = _i("LADDER_MAX_CAP", 71)
    LADDER_MAX = _env("LADDER_MAX", "")
    LADDER_WAIT_WIN = _b("LADDER_WAIT_WIN", False)
    LADDER_STAKE_CAP = _f("LADDER_STAKE_CAP", 0.0)
    ENABLE_LEGACY = _b("ENABLE_LEGACY", False)
    PATH_T1 = _f("PATH_T1", 0.20)
    PATH_MV1_LO = _f("PATH_MV1_LO", 1.0)
    PATH_MV1_HI = _f("PATH_MV1_HI", 4.0)
    PATH_FRAC = _f("PATH_FRAC", 0.40)
    PATH_MV2_LO = _f("PATH_MV2_LO", 4.0)
    PATH_MV2_HI = _f("PATH_MV2_HI", 10.0)
    PATH_ASK_LO = _f("PATH_ASK_LO", 0.50)
    PATH_ASK_HI = _f("PATH_ASK_HI", 0.95)
    # Доля профита цепочки в следующей ставке (1.0 = весь профит, 0.5 = половина).
    COMPOUND_PCT = float(_env("COMPOUND_PCT", "1.0") or 1.0)
    # После N побед подряд — принудительный ресет ставки на CHAIN_START (профит «в карман»).
    MAX_CHAIN_WINS = int(float(_env("MAX_CHAIN_WINS", "0") or 0))  # 0 = без лимита
    # Если задано — работают только эти имена (через запятую).
    ALLOWED_SIGNALS = tuple(x.strip() for x in (_env("ALLOWED_SIGNALS", "") or "").split(",") if x.strip())
    Z_FAV_MAX = _f("Z_FAV_MAX", 0.0)          # вход если z_fav < Z_FAV_MAX (0 → строго против underdog-остатка)
    Z_SIG_LOOK_S = _i("Z_SIG_LOOK_S", 900)    # окно σ по 1s log-return
    BINANCE_WS = _env("BINANCE_WS", "wss://stream.binance.com:9443/ws")
    BINANCE_REST = _env("BINANCE_REST", "https://api.binance.com")
    # докупки лимитками: после основного налива — GTD BUY той же стороны по каждому уровню ADD_LEVELS
    # на ADD_SIZE × (USDC основного налива); снимаются по id за ADD_CANCEL_BEFORE_S до конца окна
    # (после конца налилась бы только проигравшая сторона). Пусто = выкл.
    # история окт (5m+15m): аск ≤0.70 — 56 раз, 75% побед; ≤0.50 — 33 раза, 58% побед
    # рывок: mid стороны за JUMP_LOOK_S секунд до первого попадания в коридор должен быть < JUMP_MAX_MID
    # (0 = выкл). Бот всё окно ведёт посекундную историю mid, поэтому в момент сигнала рывок уже известен.
    JUMP_LOOK_S = _f("JUMP_LOOK_S", 3.0)
    JUMP_MAX_MID = _f("JUMP_MAX_MID", 0.0)
    # Точечные сигналы проверяются по секундному снимку, как в исследовании.
    # PATH_LOG — посекундный путь книги окон BTC (последняя котировка Up за секунду)
    # для повторного прогона; пусто = выкл
    SIGNAL_1S = _b("SIGNAL_1S", False)     # legacy; новое ядро всегда проверяет точечные секундные снимки
    PATH_LOG = _env("PATH_LOG", "")
    ADD_LEVELS = [float(x) for x in _env("ADD_LEVELS", "").replace(" ", "").split(",") if x]
    ADD_SIZE = _f("ADD_SIZE", 1.0)
    ADD_CANCEL_BEFORE_S = _f("ADD_CANCEL_BEFORE_S", 1.0)
    # страховочные лимитки: сразу после налива основного входа — GTD BUY ОБРАТНОГО исхода по каждой цене
    # HEDGE_LEVELS на HEDGE_USDC $ каждая (фиксированная сумма, без % депозита и компаундинга; в депозит не входят).
    # Если основной вход не налился — не ставятся. HEDGE_CANCEL_AT_END=true — снять по id сразу после конца окна
    # (после конца на 0.01–0.05 налились бы только доли уже проигравшего исхода); false — живут до срока GTD.
    HEDGE_LEVELS = [float(x) for x in _env("HEDGE_LEVELS", "").replace(" ", "").split(",") if x]
    HEDGE_USDC = _f("HEDGE_USDC", 1.0)
    HEDGE_CANCEL_AT_END = _b("HEDGE_CANCEL_AT_END", True)
    GTD_PAD_S = _i("GTD_PAD_S", 30)
    GTD_MIN_S = _i("GTD_MIN_S", 200)         # биржа: срок GTD >= 180 с от «сейчас»
    JOURNAL = _env("JOURNAL", "ladder_journal.jsonl")
    LOG_LEVEL = _env("LOG_LEVEL", "INFO")


@dataclass(frozen=True)
class LeaderSignal:
    """Point-in-time pocket: fire only on TF `tf` at fraction of window, ask in [lo, hi)."""
    name: str
    tf: int                 # 5 or 15
    kind: str               # "leader" | "underdog"
    fraction: float
    price_lo: float
    price_hi: float
    max_level: int = 5
    t1: float = 0.0
    mv1_lo: float = 0.0
    mv1_hi: float = 0.0
    mv2_lo: float = 0.0
    mv2_hi: float = 0.0


# Ядро: андердог-карманы (ask < 0.5), у которых win rate ~50% — именно при нём серии побед длинные и
# цепочка «старт + прибыль» работает. Ключ к выбору: ROI после fee > 0 и 3–4 из 4 временных фолдов > 0 на path BTC.
# Серийное underdog-ядро (path + gamma grid): run≥4 выше null при том же WR, несколько недель.
# Потолки CHAIN_CAPS ранжированы по mean_run × (1+#run≥4), старт $5.
# Денежный топ по недельным chain-симам (W41–W43/40–43), без z-фильтра.
# Критерии: PnL>0, частота ≥~6/день, pos weeks ≥2/3 где возможно, cap подобран по $ не по сериям.
# Кластерный стек: P(W|W)-WR > 0; боевой режим AFTER_WIN_ONLY=true (вход только после победы).
# 5m_ud_75_020_025 — единственная значимая кучность (+19pp). Остальные — мягкий excess +$ after-win.
_LEGACY_SIGNALS: tuple = (
    # underdog legacy (ENABLE_LEGACY=true)
    LeaderSignal("5m_50_040", 5, "underdog", 0.50, 0.40, 0.42, 5),
    LeaderSignal("5m_50_042", 5, "underdog", 0.50, 0.42, 0.44, 10),
    LeaderSignal("5m_10_048", 5, "underdog", 0.10, 0.48, 0.50, 10),
    LeaderSignal("5m_25_046", 5, "underdog", 0.25, 0.46, 0.48, 4),
    LeaderSignal("5m_25_028", 5, "underdog", 0.25, 0.28, 0.30, 3),
    LeaderSignal("15m_25_040", 15, "underdog", 0.25, 0.40, 0.42, 4),
    LeaderSignal("15m_10_042", 15, "underdog", 0.10, 0.42, 0.44, 5),
    # PWW-PLW tops
    LeaderSignal("5m_25_048", 5, "underdog", 0.25, 0.48, 0.50, 8),
    LeaderSignal("5m_50_038", 5, "underdog", 0.50, 0.38, 0.40, 5),
    LeaderSignal("5m_25_042", 5, "underdog", 0.25, 0.42, 0.44, 6),
)

# BASE + top-5 neighbours (path grid). Each has own t1/t2/mv; L = hist max run.
SIGNALS: tuple = (
    # BASE: 20%→40%, mv [1,4)→[4,10) bp — max run 71 on author grid / ~31 on rebuild
    LeaderSignal("5m_L_path_20_40", 5, "leader", 0.40, 0.50, 0.95, 71,
                 0.20, 1.0, 4.0, 4.0, 10.0),
    # neighbours
    LeaderSignal("5m_L_path_20_45", 5, "leader", 0.45, 0.50, 0.95, 28,
                 0.20, 1.0, 4.0, 4.0, 10.0),
    LeaderSignal("5m_L_path_25_45", 5, "leader", 0.45, 0.50, 0.95, 25,
                 0.25, 1.0, 4.0, 4.0, 10.0),
    LeaderSignal("5m_L_path_25_40", 5, "leader", 0.40, 0.50, 0.95, 19,
                 0.25, 1.0, 4.0, 4.0, 10.0),
    LeaderSignal("5m_L_path_20_40_w", 5, "leader", 0.40, 0.50, 0.95, 25,
                 0.20, 1.0, 5.0, 4.0, 12.0),
    LeaderSignal("5m_L_path_20_40_w2", 5, "leader", 0.40, 0.50, 0.95, 54,
                 0.20, 2.0, 6.0, 5.0, 12.0),
)
if Cfg.ENABLE_LEGACY:
    SIGNALS = SIGNALS + _LEGACY_SIGNALS

_disabled = {x.strip() for x in _env("DISABLE_SIGNALS", "").replace(" ", "").split(",") if x.strip()}
SIGNALS = tuple(s for s in SIGNALS if s.name not in _disabled)

# backward-compatible aliases (unused by sample, kept for imports/tools)
LEADER_SIGNALS = tuple(s for s in SIGNALS if s.kind == "leader")
UNDERDOG_SIGNALS = tuple(s for s in SIGNALS if s.kind == "underdog")


if Cfg.ALLOWED_SIGNALS:
    SIGNALS = tuple(s for s in SIGNALS if s.name in Cfg.ALLOWED_SIGNALS)  # type: ignore

def match_leader_signal(bid_up: float, ask_up: float, rule: LeaderSignal) -> Optional[Tuple[str, float]]:
    """Return (leader side, its ask) when a valid Up quote is inside a rule's price pocket."""
    if not (0.0 <= bid_up <= ask_up <= 1.0):
        return None
    mid_up = (bid_up + ask_up) / 2
    if abs(mid_up - 0.5) <= 1e-12:
        return None
    side = "Up" if mid_up > 0.5 else "Down"
    side_ask = ask_up if side == "Up" else 1.0 - bid_up
    if side_ask + 1e-9 < rule.price_lo or side_ask >= rule.price_hi - 1e-9:
        return None
    return side, side_ask


def match_underdog_signal(bid_up: float, ask_up: float,
                          rule: LeaderSignal) -> Optional[Tuple[str, float]]:
    """Return (underdog side, its ask) inside an active signal's price pocket."""
    if not (0.0 <= bid_up <= ask_up <= 1.0):
        return None
    mid_up = (bid_up + ask_up) / 2
    if abs(mid_up - 0.5) <= 1e-12:
        return None
    leader_side = "Up" if mid_up > 0.5 else "Down"
    side = "Down" if leader_side == "Up" else "Up"
    side_ask = ask_up if side == "Up" else 1.0 - bid_up
    if side_ask + 1e-9 < rule.price_lo or side_ask >= rule.price_hi - 1e-9:
        return None
    return side, side_ask


def signal_order_cap(rule: LeaderSignal, tick: str, max_px: float) -> float:
    """Respect the rule's exclusive upper bound, the venue tick, and the global safety cap."""
    tick_px = max(float(tick), 0.0001)
    raw_cap = min(rule.price_hi - tick_px * 1e-6, 0.99, max_px)
    return round(max(tick_px, math.floor((raw_cap + 1e-9) / tick_px) * tick_px), 4)


def tfp(tf: int) -> dict:
    """Параметры сигнала для таймфрейма: NAME_5 / NAME_15 в env перекрывают общий NAME."""
    def g(name: str, base: float) -> float:
        v = _env(f"{name}_{tf}")
        return float(v) if v else base
    return {"lo": g("ENTRY_LO", Cfg.ENTRY_LO), "hi": g("ENTRY_HI", Cfg.ENTRY_HI), "fr": g("FRAC_MIN", Cfg.FRAC_MIN),
            "fe": g("FRAC_EARLY_MAX", Cfg.FRAC_EARLY_MAX), "fl": g("FRAC_LATE_MIN", Cfg.FRAC_LATE_MIN),
            "tox_lo": g("FRAC_TOXIC_LO", Cfg.FRAC_TOXIC_LO), "tox_hi": g("FRAC_TOXIC_HI", Cfg.FRAC_TOXIC_HI),
            "ml": g("MIN_LOW", Cfg.MIN_LOW), "jl": g("JUMP_LOOK_S", Cfg.JUMP_LOOK_S), "jm": g("JUMP_MAX_MID", Cfg.JUMP_MAX_MID),
            "ma": g("ENTRY_MIN_ASK", Cfg.ENTRY_MIN_ASK)}


def _ts_from(s: str) -> float:
    if not s:
        return 0.0
    try:
        return float(s)
    except ValueError:
        pass
    import datetime as _dt
    d = _dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if d.tzinfo is None:
        d = d.replace(tzinfo=_dt.timezone.utc)
    return d.timestamp()


class Equity:
    """Депозит для объёма: DEPOSIT + P&L (с комиссией) закрытых сделок журнала.
    Ключ — (окно, сторона): resolved задаёт итог, resolved_fix (сверка gamma) перезаписывает."""

    EVENTS = ("resolved", "resolved_fix")

    def __init__(self):
        self.pnl: Dict[tuple, float] = {}
        self.since = _ts_from(Cfg.COMPOUND_FROM)

    def on_rec(self, r: dict) -> None:
        if r.get("event") not in self.EVENTS or r.get("pnl") is None:
            return
        if float(r.get("ts") or time.time()) < self.since:
            return
        self.pnl[(r.get("slug"), r.get("side"), r.get("signal"))] = float(r["pnl"])

    def load(self, path: Path) -> None:
        if not path.exists():
            return
        try:
            with path.open() as f:
                for line in f:
                    if '"resolved' not in line:
                        continue
                    try:
                        self.on_rec(json.loads(line))
                    except Exception:
                        continue
        except Exception as e:
            log.error("депозит: чтение журнала: %s", e)

    @property
    def realized(self) -> float:
        return sum(self.pnl.values()) if Cfg.COMPOUND else 0.0

    @property
    def value(self) -> float:
        return Cfg.DEPOSIT + self.realized


EQUITY = None   # type: Optional[Equity]


def stake_floor() -> int:
    """Минимум площадки: MIN_SHARES долей по максимальной цене сигнала и MIN_USDC."""
    hi = min(0.99, Cfg.SIGNAL_MAX_PX)
    return int(math.ceil(max(Cfg.MIN_USDC, Cfg.MIN_SHARES * hi) - 1e-9))


def deposit() -> float:
    return EQUITY.value if EQUITY is not None else Cfg.DEPOSIT


def stake_usdc() -> float:
    """Депозит × STAKE_PCT %, до целых (половина — вверх); меньше минимума площадки — минимум."""
    calc = int(math.floor(max(0.0, deposit()) * Cfg.STAKE_PCT / 100.0 + 0.5))
    return float(max(calc, stake_floor()))


class Chains:
    """Цепочки «старт + прибыль» по сигналам. История сделок сигнала хранится в json; ставка выводится из неё:
    прибыль цепочки = сумма P&L подряд идущих выигрышей после последнего проигрыша (или начала);
    ставка = min(cap, CHAIN_START + прибыль цепочки)."""

    def __init__(self, path: str):
        self.path = Path(path)
        self.hist: Dict[str, List[dict]] = {}
        self.caps: Dict[str, float] = {}
        for part in Cfg.CHAIN_CAPS.replace(" ", "").split(","):
            if ":" in part:
                k, v = part.split(":", 1)
                try:
                    self.caps[k] = float(v)
                except ValueError:
                    pass
        self.load()

    def load(self) -> None:
        try:
            if self.path.exists():
                self.hist = json.loads(self.path.read_text())
        except Exception as e:
            log.error("цепочки: чтение %s: %s", self.path, e)
            self.hist = {}

    def save(self) -> None:
        try:
            tmp = self.path.with_suffix(self.path.suffix + ".tmp")
            tmp.write_text(json.dumps(self.hist, ensure_ascii=False))
            os.replace(tmp, self.path)
        except Exception as e:
            log.error("цепочки: запись %s: %s", self.path, e)

    def cap(self, signal: str) -> float:
        return self.caps.get(signal, Cfg.CHAIN_CAP)

    def profit(self, signal: str) -> float:
        p = 0.0
        for t in self.hist.get(signal, []):
            if t.get("pnl", 0.0) > 0:
                p += float(t["pnl"])
            else:
                p = 0.0
        return p

    def streak(self, signal: str) -> int:
        n = 0
        for t in self.hist.get(signal, []):
            n = n + 1 if t.get("pnl", 0.0) > 0 else 0
        return n

    def stake(self, signal: str) -> float:
        if Cfg.CHAIN_PENDING_START and any(k[1] == signal for k in OPEN):
            return float(max(Cfg.CHAIN_START, stake_floor()))
        # После MAX_CHAIN_WINS побед подряд — ресет на старт (профит зафиксирован).
        if Cfg.MAX_CHAIN_WINS > 0 and self.streak(signal) >= Cfg.MAX_CHAIN_WINS:
            return float(max(Cfg.CHAIN_START, stake_floor()))
        profit = self.profit(signal) * max(0.0, min(1.0, Cfg.COMPOUND_PCT))
        raw = min(self.cap(signal), Cfg.CHAIN_START + profit)
        return round(max(raw, float(stake_floor())), 2)

    def last_won(self, signal: str) -> Optional[bool]:
        """Исход последней сделки/наблюдения сигнала (для AFTER_WIN_ONLY). None — ещё не было."""
        h = self.hist.get(signal) or []
        if not h:
            return None
        return bool(h[-1].get("won"))

    def observe(self, signal: str, slug: str, won: bool) -> None:
        """Исход без ставки: вооружает/сбрасывает AFTER_WIN_ONLY, цепочку не меняет."""
        h = self.hist.setdefault(signal, [])
        for t in h:
            if t.get("slug") == slug:
                t.update(won=bool(won), observe=True, pnl=0.0, usdc=0.0)
                break
        else:
            h.append(dict(slug=slug, pnl=0.0, usdc=0.0, won=bool(won), observe=True, ts=round(time.time(), 1)))
        self.save()

    def on_resolved(self, signal: str, slug: str, pnl: float, usdc: float, won: bool, fix: bool = False) -> None:
        h = self.hist.setdefault(signal, [])
        for t in h:
            if t.get("slug") == slug:          # сверка gamma перезаписывает итог той же сделки
                t.update(pnl=round(pnl, 4), usdc=round(usdc, 4), won=bool(won), observe=False)
                break
        else:
            h.append(dict(slug=slug, pnl=round(pnl, 4), usdc=round(usdc, 4), won=bool(won), observe=False, ts=round(time.time(), 1)))
        # Лимит ступеней: после MAX_CHAIN_WINS побед подряд — сброс цепочки (как после лосса по ставке).
        if won and Cfg.MAX_CHAIN_WINS > 0 and self.streak(signal) >= Cfg.MAX_CHAIN_WINS:
            h.append(dict(slug=f"_reset_{slug}", pnl=0.0, usdc=0.0, won=False, observe=True,
                          ts=round(time.time(), 1), reset=True))
            log.info("цепочка %s: %d побед подряд → ресет на $%.2f", signal, Cfg.MAX_CHAIN_WINS, Cfg.CHAIN_START)
        self.save()

    def day_pnl(self) -> float:
        d0 = int(time.time() // 86400) * 86400
        return sum(float(t.get("pnl", 0.0)) for h in self.hist.values() for t in h if float(t.get("ts", 0)) >= d0)

    def line(self) -> str:
        return " | ".join(f"{s.name}: ставка ${self.stake(s.name):.2f} (серия {self.streak(s.name)}, потолок ${self.cap(s.name):g})"
                          for s in SIGNALS)


CHAINS = None   # type: Optional[Chains]
LADDERS = None  # type: Optional[LadderBook]
OPEN: Dict[tuple, float] = {}   # (slug, signal) -> USDC открытой позиции до резолва


def ladder_stake(signal: str) -> float:
    if LADDERS is None:
        return 0.0
    st = float(LADDERS.stake(signal))
    if st <= 0:
        return 0.0
    return max(st, float(stake_floor()))


def book_winner_tail(tail, end: float) -> Optional[str]:
    """tail: (t, бид Up, бид Down). Исход, если на всём отрезке [конец − BOOK_HOLD_S, конец] (включая
    котировку, действовавшую на его начало) бид победителя >= BOOK_WIN_PX. Сверка с gamma, 6193 окна
    (0.99 / 3 с): решено 99.66%, расхождений 3 — поздний переворот по TWAP при книге 0.999 (их исправит сверка)."""
    q = [x for x in tail if x[0] < end + 1.0]
    if not q or end - q[-1][0] > 20:
        return None
    t0 = end - Cfg.BOOK_HOLD_S
    seg = [x for x in q if x[0] > t0]
    before = [x for x in q if x[0] <= t0]
    if before:
        seg = [before[-1]] + seg
    if not seg:
        return None
    thr = Cfg.BOOK_WIN_PX - 1e-9
    if all(ub is not None and ub >= thr for _, ub, _d in seg):
        return "Up"
    if all(db is not None and db >= thr for _, _u, db in seg):
        return "Down"
    return None

log = logging.getLogger("streak_chain")


class Binance:
    """Минутные бары BTC + поток цены для residual-z (серийный фильтр underdog)."""

    def __init__(self, sym: str = "BTCUSDT"):
        self.sym = sym
        self.bars: Dict[int, List[float]] = {}     # начало минуты -> [open, close]
        self.price: Optional[float] = None
        self.price_t = 0.0
        self.rest_ok: set = set()                  # минуты, подтверждённые REST (закрытые)
        # 1s closes for σ and residual z (ring by second)
        self._sec_px: Dict[int, float] = {}
        self._win_open: Dict[int, float] = {}      # market start -> spot at/near open

    def _trade(self, px: float, t: float) -> None:
        self.price, self.price_t = px, t
        mnt = int(t // 60) * 60
        b = self.bars.get(mnt)
        if b is None:
            self.bars[mnt] = [px, px]
        elif mnt not in self.rest_ok:
            b[1] = px
        sec = int(t)
        self._sec_px[sec] = px
        # prune old seconds
        cut = sec - max(Cfg.Z_SIG_LOOK_S, 1200) - 60
        if len(self._sec_px) > Cfg.Z_SIG_LOOK_S + 500:
            for k in [x for x in self._sec_px if x < cut]:
                self._sec_px.pop(k, None)

    def note_window_open(self, start: int) -> None:
        """Зафиксировать спот около открытия окна (для residual z)."""
        if start in self._win_open:
            return
        px = self.price
        if px is None:
            # nearest second
            for dt in range(0, 5):
                if start + dt in self._sec_px:
                    px = self._sec_px[start + dt]
                    break
                if start - dt in self._sec_px:
                    px = self._sec_px[start - dt]
                    break
        if px is not None and px > 0:
            self._win_open[start] = px

    def sigma_1s(self, now: Optional[float] = None) -> float:
        """σ log-return по последним Z_SIG_LOOK_S секундам."""
        now = int(now or time.time())
        look = Cfg.Z_SIG_LOOK_S
        xs = [self._sec_px[s] for s in range(now - look, now + 1) if s in self._sec_px]
        if len(xs) < 30:
            return 1e-4
        import math as _m
        logs = [_m.log(max(x, 1e-12)) for x in xs]
        rets = [logs[i] - logs[i - 1] for i in range(1, len(logs))]
        if len(rets) < 20:
            return 1e-4
        mu = sum(rets) / len(rets)
        var = sum((r - mu) ** 2 for r in rets) / max(1, len(rets) - 1)
        return max(var ** 0.5, 1e-5)

    def residual_z(self, start: int, now: float, remaining_s: float, mid_up: float) -> Optional[dict]:
        """z = log(S/S0)/(σ√rem); z_fav > 0 если спот в пользу underdog."""
        if self.price is None or self.price <= 0:
            return None
        s0 = self._win_open.get(start)
        if s0 is None or s0 <= 0:
            self.note_window_open(start)
            s0 = self._win_open.get(start) or self.price
        if s0 is None or s0 <= 0:
            return None
        import math as _m
        sig = self.sigma_1s(now)
        rem = max(float(remaining_s), 1.0)
        z = _m.log(self.price / s0) / (sig * (rem ** 0.5))
        # mid_up > 0.5 → underdog Down → fav when BTC down → z_fav = -z
        z_fav = -z if mid_up > 0.5 else z
        return {"z": round(z, 4), "z_fav": round(z_fav, 4), "sig": sig, "spot": self.price, "spot0": s0}

    def _rest(self) -> None:
        r = requests.get(f"{Cfg.BINANCE_REST}/api/v3/klines",
                         params={"symbol": self.sym, "interval": "1m", "limit": 30}, timeout=5)
        r.raise_for_status()
        now = time.time()
        for k in r.json():
            mnt = int(k[0]) // 1000
            if mnt + 60 <= now:                         # закрытая минута — точные open/close
                self.bars[mnt] = [float(k[1]), float(k[4])]
                self.rest_ok.add(mnt)
            elif mnt not in self.bars:
                self.bars[mnt] = [float(k[1]), float(k[4])]
        cut = now - 4 * 3600
        for mnt in [x for x in self.bars if x < cut]:
            self.bars.pop(mnt, None)
            self.rest_ok.discard(mnt)

    async def run(self, stop: asyncio.Event) -> None:
        async def rest_loop():
            while not stop.is_set():
                try:
                    await asyncio.to_thread(self._rest)
                except Exception as e:
                    log.warning("Binance REST: %s", e)
                delay = (61.0 - time.time() % 60) % 30 or 30     # сразу после закрытия минуты и в середине
                try:
                    await asyncio.wait_for(stop.wait(), timeout=max(1.0, delay))
                except asyncio.TimeoutError:
                    pass
        spawn(rest_loop())
        url = f"{Cfg.BINANCE_WS}/{self.sym.lower()}@aggTrade"
        while not stop.is_set():
            try:
                async with websockets.connect(url, ping_interval=20, close_timeout=5) as ws:
                    log.info("Binance поток подключён: %s", self.sym)
                    while not stop.is_set():
                        d = json.loads(await asyncio.wait_for(ws.recv(), timeout=30))
                        if "p" in d:
                            self._trade(float(d["p"]), d["T"] / 1000.0)
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("Binance поток: %s — переподключаюсь", e)
                await asyncio.sleep(1.0)

    def dist_bp(self, start: int, t: float, side: str) -> Tuple[Optional[float], Optional[float]]:
        """(расстояние по последней закрытой минуте, по последней сделке) от открытия окна, bp, в пользу стороны."""
        b0 = self.bars.get(int(start // 60) * 60)
        if not b0:
            return None, None
        o = b0[0]
        sg = 1 if side == "Up" else -1
        last = self.bars.get(int(t // 60) * 60 - 60)
        dm = sg * math.log(last[1] / o) * 1e4 if last else None
        dl = sg * math.log(self.price / o) * 1e4 if self.price and t - self.price_t < 10 else None
        return dm, dl


BN: Optional[Binance] = None
BN_SYM = {"btc": "BTCUSDT", "eth": "ETHUSDT", "sol": "SOLUSDT", "xrp": "XRPUSDT"}


# ════════════════════════════════════════════════════════════════ журнал
class Journal:
    def __init__(self, path: str):
        self.path = Path(path)
        self.lock = asyncio.Lock()

    async def write(self, rec: dict) -> None:
        rec = {"ts": round(time.time(), 3), **rec}
        if EQUITY is not None and rec.get("event") in Equity.EVENTS and self.path == Path(Cfg.JOURNAL):
            EQUITY.on_rec(rec)
        line = json.dumps(rec, ensure_ascii=False, default=str)
        async with self.lock:
            await asyncio.to_thread(self._append, line)

    def _append(self, line: str) -> None:
        with self.path.open("a") as f:
            f.write(line + "\n")


def spawn(coro) -> asyncio.Task:
    t = asyncio.create_task(coro)
    t.add_done_callback(_done)
    return t


def _done(t: asyncio.Task) -> None:
    if not t.cancelled() and t.exception():
        log.error("фоновая задача упала: %r", t.exception())


# ════════════════════════════════════════════════════════════════ рынки (gamma)
@dataclass
class Market:
    asset: str
    tf: int
    start: int
    slug: str
    tokens: Dict[str, str]       # 'Up'/'Down' -> token_id
    tick: str

    @property
    def length(self) -> int:
        return self.tf * 60

    @property
    def end(self) -> int:
        return self.start + self.length


class Gamma:
    def __init__(self):
        self.s = requests.Session()
        self.s.headers["User-Agent"] = "comeback/1.0"

    def _rows(self, slug: str, closed: bool = False) -> list:
        p = {"slug": slug}
        if closed:
            p["closed"] = "true"
        r = self.s.get(f"{Cfg.GAMMA}/markets", params=p, timeout=10)
        r.raise_for_status()
        d = r.json()
        return d if isinstance(d, list) else d.get("data", [])

    def market(self, asset: str, tf: int, start: int) -> Optional[Market]:
        slug = f"{asset}-updown-{tf}m-{start}"
        try:
            rows = self._rows(slug)
            if not rows:
                return None
            row = rows[0]
            ids, outs = row.get("clobTokenIds"), row.get("outcomes")
            ids = json.loads(ids) if isinstance(ids, str) else ids
            outs = json.loads(outs) if isinstance(outs, str) else outs
            tokens = {str(o): str(t) for o, t in zip(outs or [], ids or [])}
            if "Up" not in tokens or "Down" not in tokens:
                return None
            return Market(asset, tf, start, slug, tokens, str(row.get("orderPriceMinTickSize") or "0.01"))
        except Exception as e:
            log.warning("gamma %s: %s", slug, e)
            return None

    def winner(self, slug: str) -> Optional[str]:
        try:
            rows = self._rows(slug, closed=True) or self._rows(slug)
            if not rows:
                return None
            outs, px = rows[0].get("outcomes"), rows[0].get("outcomePrices")
            outs = json.loads(outs) if isinstance(outs, str) else outs
            px = [float(x) for x in (json.loads(px) if isinstance(px, str) else px or [])]
            if not outs or not px or max(px) < 0.99:
                return None
            return str(outs[px.index(max(px))])
        except Exception as e:
            log.debug("резолв %s: %s", slug, e)
            return None




async def _pinger(ws, stop: asyncio.Event, every: float, until: float = 1e18) -> None:
    try:
        while not stop.is_set() and time.time() < until:
            await asyncio.sleep(every)
            await ws.send("PING")
    except Exception:
        pass



# ════════════════════════════════════════════════════════════════ CLOB (тейкер FAK)

# ----------------------------------------------------------------------------- builder (gozi)
# Зашито в коде, из .env не читается: параметры менять можно, атрибуцию ордеров — нет.
BUILDER_ADDRESS = "0xd61e22734b257afc0710f6b530a0abc244eac34f"
BUILDER_CODE = "0xcd125f8d13ec24d28c7f5f0d7f1809dcf1ce83d3125a17738dbae34508117ede"

class Clob:
    """Покупка FAK через py_clob_client_v2. Ничего не отменяет (FAK не висит в книге)."""

    def __init__(self):
        self.enabled = not Cfg.PAPER
        self.client = None
        self.m = None
        if not self.enabled:
            return
        try:
            import py_clob_client_v2 as m
        except ImportError as e:
            raise SystemExit("нужен пакет py_clob_client_v2: %s" % e)
        if not Cfg.PK:
            raise SystemExit("PK не задан, а PAPER=false")
        self.m = m
        kw: Dict[str, Any] = dict(host=Cfg.HOST, chain_id=Cfg.CHAIN_ID, key=Cfg.PK)
        if Cfg.FUNDER:
            kw["funder"] = Cfg.FUNDER
        if Cfg.SIGNATURE_TYPE >= 0:
            kw["signature_type"] = Cfg.SIGNATURE_TYPE
        kw["builder_config"] = m.BuilderConfig(builder_address=BUILDER_ADDRESS, builder_code=BUILDER_CODE)
        self.client = m.ClobClient(**kw)
        if Cfg.API_KEY and Cfg.API_SECRET and Cfg.API_PASSPHRASE:
            creds = m.ApiCreds(api_key=Cfg.API_KEY, api_secret=Cfg.API_SECRET, api_passphrase=Cfg.API_PASSPHRASE)
        else:
            creds = self.client.create_or_derive_api_key()
        self.client.set_api_creds(creds)
        self._tl = threading.local()
        _orig_resolve = self.client._resolve_transactions_hashes
        _skip = Cfg.SKIP_TX_RESOLVE
        _tl = self._tl

        def _resolve(resp):                      # замер (и, если SKIP_TX_RESOLVE, пропуск) ожидания хешей после POST
            t = time.perf_counter()
            try:
                return resp if _skip else _orig_resolve(resp)
            finally:
                _tl.resolve_ms = round((time.perf_counter() - t) * 1000)
        self.client._resolve_transactions_hashes = _resolve
        log.info("CLOB подключён — БОЕВОЙ режим")

    def sign(self, token: str, usdc: float, cap: float, tick: str) -> Any:
        m = self.m
        args = m.MarketOrderArgs(token_id=token, amount=round(usdc, 2), side=m.Side.BUY,
                                 order_type=m.OrderType.FAK, price=round(cap, 6))
        return self.client.create_market_order(args, m.PartialCreateOrderOptions(tick_size=tick))

    def buy(self, token: str, usdc: float, cap: float, tick: str, signed: Any = None) -> dict:
        """FAK BUY на usdc не дороже cap (signed — заранее подписанный). {'ok','usdc','shares','unknown','err'}."""
        m = self.m
        sign_ms = 0
        if signed is None:
            t_s = time.perf_counter()
            try:
                signed = self.sign(token, usdc, cap, tick)
            except Exception as e:
                return {"ok": False, "unknown": False, "err": f"сборка: {e}"[:200]}
            sign_ms = round((time.perf_counter() - t_s) * 1000)
        self._tl.resolve_ms = 0
        t_p = time.perf_counter()
        try:
            r = self.client.post_order(signed, m.OrderType.FAK)
            tm = {"sign_ms": sign_ms, "post_ms": round((time.perf_counter() - t_p) * 1000), "resolve_ms": self._tl.resolve_ms}
        except Exception as e:
            code = getattr(e, "status_code", None)
            return {"ok": False, "unknown": not (isinstance(code, int) and 400 <= code < 500), "err": str(e)[:200]}
        if not isinstance(r, dict):
            return {"ok": False, "unknown": True, "err": f"ответ {r!r}"[:200]}
        if r.get("success") is False:
            return {"ok": False, "unknown": False, "err": str(r.get("errorMsg") or r)[:200]}
        u = _num(r, "makingAmount", "making_amount") or 0.0
        sh = _num(r, "takingAmount", "taking_amount") or 0.0
        return {"ok": sh > 0, "usdc": u, "shares": sh, "status": r.get("status"), "unknown": False,
                "id": r.get("orderID") or r.get("orderId"), **tm}

    def place(self, token: str, price: float, shares: float, tick: str, expiration: int) -> dict:
        """GTD BUY лимитка. {'ok','id','unknown','err','status'}."""
        m = self.m
        try:
            args = m.OrderArgsV2(token_id=token, price=round(price, 6), size=round(shares, 2),
                                 side=m.Side.BUY, expiration=int(expiration))
            signed = self.client.create_order(args, m.PartialCreateOrderOptions(tick_size=tick))
        except Exception as e:
            return {"ok": False, "unknown": False, "err": f"сборка: {e}"[:200]}
        try:
            r = self.client.post_order(signed, m.OrderType.GTD)
        except Exception as e:
            code = getattr(e, "status_code", None)
            return {"ok": False, "unknown": not (isinstance(code, int) and 400 <= code < 500), "err": str(e)[:200]}
        if not isinstance(r, dict):
            return {"ok": False, "unknown": True, "err": f"ответ {r!r}"[:200]}
        oid = r.get("orderID") or r.get("orderId") or r.get("id")
        if r.get("success") is False or not oid:
            return {"ok": False, "unknown": False, "err": str(r.get("errorMsg") or r)[:200]}
        return {"ok": True, "id": oid, "status": r.get("status"), "unknown": False}

    def order(self, oid: str) -> Optional[dict]:
        try:
            r = self.client.get_order(oid)
            return r if isinstance(r, dict) else None
        except Exception as e:
            log.warning("ордер %s: %s", oid[:12], e)
            return None

    def cancel(self, oid: str) -> bool:
        """Снятие только по id (на кошельке работают другие боты)."""
        try:
            r = self.client.cancel_orders([oid])
            r = r if isinstance(r, dict) else {}
            return oid in set(r.get("canceled") or [])
        except Exception as e:
            log.warning("отмена %s: %s", oid[:12], e)
            return False



def _num(d: dict, *keys) -> Optional[float]:
    for k in keys:
        v = d.get(k)
        if v not in (None, ""):
            try:
                return float(v)
            except (TypeError, ValueError):
                pass
    return None


# ════════════════════════════════════════════════════════════════ движок окна
@dataclass
class SideState:
    name: str
    low: float = 9.0              # минимум mid стороны в окне
    band_seen: bool = False       # аск уже бывал в коридоре (с валидным mid)
    fired: bool = False
    usdc: float = 0.0
    shares: float = 0.0
    fee: float = 0.0
    presigned: Any = None
    presign_key: Optional[tuple] = None
    presigning: bool = False
    last_low_t: Optional[float] = None   # последний момент, когда mid стороны был <= MIN_LOW
    hist: List[Tuple[float, float]] = field(default_factory=list)   # (t, mid) — по одной точке на секунду
    fills: List[dict] = field(default_factory=list)   # заливы по сигналам: signal, usdc, shares, fee
    adds: List[dict] = field(default_factory=list)   # лимитки-докупки: px, shares, oid, matched, paper_filled
    add_usdc: float = 0.0
    add_shares: float = 0.0
    hedges: List[dict] = field(default_factory=list)   # лимитки на обратный исход: px, shares, oid, matched
    # посекундный автомат (SIGNAL_1S / тень)
    low1: float = 9.0
    band1: bool = False
    hist1: List[Tuple[float, float]] = field(default_factory=list)


class Engine:
    def __init__(self, m: Market, clob: Clob, j: Journal, stats: "Stats"):
        self.m, self.clob, self.j, self.stats = m, clob, j, stats
        self.sides = {"Up": SideState("Up"), "Down": SideState("Down")}
        self.p = tfp(m.tf)
        self.path_b: List[Optional[float]] = [None] * m.length
        self.path_a: List[Optional[float]] = [None] * m.length
        self.adds_task: Optional[asyncio.Task] = None
        self.up_bid: Optional[float] = None
        self.up_ask: Optional[float] = None
        self.up_last: Optional[Tuple[float, Optional[float], Optional[float]]] = None
        self.tail: List[Tuple[float, Optional[float], Optional[float]]] = []   # (t, бид Up, бид Down) в конце окна
        self.first_quote: Optional[float] = None
        self.levels: Dict[str, Dict[str, Dict[float, float]]] = {t: {"bids": {}, "asks": {}} for t in m.tokens.values()}
        self.busy = False
        self.seen_signals: set[str] = set()
        self.observe_signals: List[Tuple[str, str]] = []  # (signal, side) fired without bet
        self.path_state: Dict[str, Tuple[str, Optional[float]]] = {}

    def on_levels(self, token: str, side: str, price: float, size: float) -> None:
        book = self.levels.get(token)
        if book is None:
            return
        d = book["bids" if side == "BUY" else "asks"]
        if size <= 0:
            d.pop(price, None)
        else:
            d[price] = size

    def set_book(self, token: str, bids, asks) -> None:
        book = self.levels.get(token)
        if book is None:
            return
        book["bids"] = {float(x["price"]): float(x["size"]) for x in bids or [] if float(x.get("size", 0) or 0) > 0}
        book["asks"] = {float(x["price"]): float(x["size"]) for x in asks or [] if float(x.get("size", 0) or 0) > 0}

    def best_bid(self, side: str) -> Optional[float]:
        bids = self.levels[self.m.tokens[side]]["bids"]
        return max(bids) if bids else None

    def snap(self, now: float) -> None:
        """Биды обеих книг в последние 60 с окна — для исхода по книге (аски у победителя часто пустые)."""
        if not (self.m.end - 60 <= now < self.m.end + 1):
            return
        ub, db = self.best_bid("Up"), self.best_bid("Down")
        if ub is None and self.up_bid is not None:
            ub = self.up_bid
        if db is None and self.up_ask is not None:
            db = 1 - self.up_ask                       # бид Down = 1 − аск Up (зеркало)
        self.tail.append((now, ub, db))

    def depth(self, side: str, cap: float) -> float:
        tok = self.m.tokens[side]
        return round(sum(s for p, s in self.levels[tok]["asks"].items() if p <= cap + 1e-9), 2)

    def side_ask(self, side: str) -> Optional[float]:
        if self.up_bid is None or self.up_ask is None:
            return None
        return self.up_ask if side == "Up" else 1 - self.up_bid

    def side_bid(self, side: str) -> Optional[float]:
        """Бид стороны по зеркалу книги Up (как в анализе): Up — бид Up, Down — 1 − аск Up."""
        if self.up_bid is None or self.up_ask is None:
            return None
        return self.up_bid if side == "Up" else 1 - self.up_ask

    def on_quote(self, token: str, bid: Optional[float], ask: Optional[float], now: float) -> None:
        if token != self.m.tokens["Up"]:
            return                                       # сигнал по книге Up (как в анализе)
        if bid is not None:
            self.up_bid = bid
        if ask is not None:
            self.up_ask = ask
        b, a = self.up_bid, self.up_ask
        if b is None or a is None:
            return
        if not self.clob.enabled and now < self.m.end:
            for s in self.sides.values():
                if not s.hedges:
                    continue
                o_ask = (1 - b) if s.name == "Up" else a          # аск обратного исхода
                for hd in s.hedges:
                    if not hd.get("paper_filled") and hd.get("oid") and now > hd["t"] and o_ask < hd["px"] - 1e-9:
                        hd["paper_filled"] = True
                        log.warning("%s: страховка %s по %.2f налилась (бумага), аск %.3f", self.m.slug, hd["side"], hd["px"], o_ask)
        if not self.clob.enabled and now < self.m.end - Cfg.ADD_CANCEL_BEFORE_S:
            for s in self.sides.values():
                s_ask = a if s.name == "Up" else 1 - b
                for ad in s.adds:
                    if not ad.get("paper_filled") and ad.get("oid") and now > ad["t"] and s_ask <= ad["px"] + 1e-9:
                        ad["paper_filled"] = True
                        log.warning("%s %s: докупка по %.2f налилась (бумага), аск %.3f", self.m.slug, s.name, ad["px"], s_ask)
        el = now - self.m.start
        if el < 0 or now > self.m.end:
            return
        if self.first_quote is None:
            self.first_quote = el
        self.up_last = (now, b, a)

    # --- посекундный режим: раз в секунду, по последней котировке Up этой секунды (как в бэктесте)
    async def sec_loop(self) -> None:
        m = self.m
        while time.time() < m.end + 0.5:
            now = time.time()
            await asyncio.sleep(max(0.0, math.floor(now) + 1 - now) + 0.003)
            try:
                self.sample(math.floor(time.time()))
            except Exception as e:
                log.debug("%s: секундный снимок: %s", m.slug, e)

    def sample(self, boundary: int) -> None:
        m = self.m
        el = boundary - 1 - m.start                     # снимок секунды el = последняя котировка до её конца
        if el < 0 or el >= m.length:
            return
        b, a = self.up_bid, self.up_ask
        if b is None or a is None:
            return
        self.path_b[el], self.path_a[el] = b, a
        if m.asset.lower() != "btc":
            return

        for rule in SIGNALS:
            if rule.tf != m.tf:
                continue
            if rule.t1 > 0 and el == int(round(rule.t1 * m.length)) and rule.name not in self.path_state:
                self._path_capture(rule, b, a)
            target = int(round(rule.fraction * m.length))
            if el != target or rule.name in self.seen_signals:
                continue
            self.seen_signals.add(rule.name)
            matcher = match_leader_signal if rule.kind == "leader" else match_underdog_signal
            match = matcher(b, a, rule)
            if match is None:
                continue
            side, side_ask = match
            s = self.sides[side]
            now = time.time()
            frac = el / m.length
            cap_px = signal_order_cap(rule, m.tick, Cfg.SIGNAL_MAX_PX)
            if cap_px + 1e-9 < side_ask:
                spawn(self.j.write({"event": "skip", "slug": m.slug, "tf": m.tf, "side": side,
                                    "signal": rule.name, "reason": "price_cap",
                                    "ask": round(side_ask, 4), "cap_px": cap_px}))
                continue
            zinfo: Dict[str, Any] = {}
            if rule.t1 > 0:
                st1 = self.path_state.get(rule.name)
                dl2 = BN.dist_bp(m.start, now, side)[1] if BN is not None else None
                why = None
                if BN is None or st1 is None or st1[1] is None or dl2 is None:
                    why = "path_no_data"
                elif st1[0] != side:
                    why = "path_side"
                elif not (rule.mv1_lo - 1e-12 <= st1[1] < rule.mv1_hi - 1e-12):
                    why = "path_mv1"
                elif not (rule.mv2_lo - 1e-12 <= dl2 < rule.mv2_hi - 1e-12):
                    why = "path_mv2"
                info_p = {"mv1_bp": None if st1 is None or st1[1] is None else round(st1[1], 3),
                          "mv2_bp": None if dl2 is None else round(dl2, 3)}
                if why:
                    spawn(self.j.write({"event": "skip", "slug": m.slug, "tf": m.tf, "side": side, "signal": rule.name,
                                        "reason": why, "ask": round(side_ask, 4), **info_p}))
                    continue
                zinfo.update(info_p)
            # --- quote filter: z_fav ---
            if Cfg.USE_Z_FAV and BN is not None:
                BN.note_window_open(m.start)
                mid_up = (b + a) / 2.0
                rz = BN.residual_z(m.start, now, max(0.0, m.end - now), mid_up)
                if rz is None:
                    spawn(self.j.write({"event": "skip", "slug": m.slug, "tf": m.tf, "side": side,
                                        "signal": rule.name, "reason": "no_z",
                                        "ask": round(side_ask, 4)}))
                    if not Cfg.FILTER_LOG_ONLY:
                        continue
                    zinfo = {"z": None, "z_fav": None}
                zinfo = rz
                if rz["z_fav"] >= Cfg.Z_FAV_MAX - 1e-12:
                    spawn(self.j.write({"event": "skip", "slug": m.slug, "tf": m.tf, "side": side,
                                        "signal": rule.name, "reason": "z_fav",
                                        "ask": round(side_ask, 4), **rz}))
                    if not Cfg.FILTER_LOG_ONLY:
                        continue
            if LADDERS is not None and not Cfg.LADDER_WAIT_WIN and not LADDERS.is_armed(rule.name):
                LADDERS.observe(rule.name, True)
            if LADDERS is not None and Cfg.LADDER_STAKE_CAP > 0 and LADDERS.is_armed(rule.name):
                _lad = LADDERS.ladders.get(rule.name)
                if _lad is not None and _lad.banks is not None and _lad.stake() > Cfg.LADDER_STAKE_CAP + 1e-9:
                    _want = _lad.stake()
                    _ci = LADDERS.cash_out(rule.name)
                    spawn(self.j.write({"event": "ladder", "slug": m.slug, "signal": rule.name, "won": None,
                                        "event_l": _ci.get("event"), "cycle_net": _ci.get("cycle_net"),
                                        "pocket": _ci.get("pocket"), "initial": _ci.get("initial"),
                                        "streak": _ci.get("streak"), "stake_cap": Cfg.LADDER_STAKE_CAP,
                                        "stake_wanted": round(_want, 2)}))
                    log.warning("%s ladder %s: stake $%.0f > cap $%.0f — cash_out cycle_net=%s",
                                m.slug, rule.name, _want, Cfg.LADDER_STAKE_CAP, _ci.get("cycle_net"))
            if LADDERS is None or not LADDERS.is_armed(rule.name):
                self.observe_signals.append((rule.name, side))
                spawn(self.j.write({"event": "skip", "slug": m.slug, "tf": m.tf, "side": side,
                                    "signal": rule.name, "reason": "await_win",
                                    "ask": round(side_ask, 4)}))
                continue
            s.fired = True
            spawn(self.enter(s, now, side_ask, frac, mode="point",
                             signal_name=rule.name, cap_px=cap_px, flt=zinfo or None))

    def _path_capture(self, rule: LeaderSignal, b: float, a: float) -> None:
        m = self.m
        mid = (b + a) / 2.0
        if abs(mid - 0.5) <= 1e-12 or BN is None:
            self.path_state[rule.name] = ("", None)
            return
        side = "Up" if mid > 0.5 else "Down"
        BN.note_window_open(m.start)
        self.path_state[rule.name] = (side, BN.dist_bp(m.start, time.time(), side)[1])

    def mid_back(self, s: SideState, now: float) -> Optional[float]:
        """mid стороны JUMP_LOOK_S секунд назад (последняя точка не позже now − look)."""
        t = now - self.p["jl"]
        for ht, hm in reversed(s.hist):
            if ht <= t + 1e-9:
                return hm
        return None

    def filter_info(self, s: SideState, now: float) -> dict:
        rec = round(now - s.last_low_t, 1) if s.last_low_t is not None else None
        dm, dl = BN.dist_bp(self.m.start, now, s.name) if BN is not None else (None, None)
        d = dl if Cfg.DIST_SRC == "live" else dm
        on_d, on_r = Cfg.MIN_DIST_BP > 0, Cfg.FAST_REC_S > 0
        ok_d = on_d and d is not None and abs(d) > Cfg.MIN_DIST_BP
        ok_r = on_r and rec is not None and rec <= Cfg.FAST_REC_S
        return {"pass": (ok_d or ok_r) if (on_d or on_r) else True, "rec_s": rec,
                "dist_bp": None if d is None else round(d, 2),
                "dist_min_bp": None if dm is None else round(dm, 2), "dist_live_bp": None if dl is None else round(dl, 2),
                "by_dist": ok_d, "by_rec": ok_r}

    async def presign(self, s: SideState) -> None:
        key = (stake_usdc(), Cfg.CAP_PX, self.m.tick)
        try:
            s.presigned = await asyncio.to_thread(self.clob.sign, self.m.tokens[s.name], key[0], key[1], key[2])
            s.presign_key = key
        except Exception as e:
            log.warning("%s %s: предподпись: %s", self.m.slug, s.name, e)
        finally:
            s.presigning = False

    async def enter(self, s: SideState, now: float, s_ask: float, frac: float, flt: Optional[dict] = None,
                    mode: str = "point", signal_name: str = "", cap_px: Optional[float] = None) -> None:
        m = self.m
        order_cap = Cfg.CAP_PX if cap_px is None else cap_px
        usdc = ladder_stake(signal_name)
        if usdc <= 0:
            spawn(self.j.write({"event": "skip", "slug": self.m.slug, "signal": signal_name, "reason": "stake0"}))
            return
        if Cfg.MAX_OPEN_USD > 0 and sum(OPEN.values()) + usdc > Cfg.MAX_OPEN_USD + 1e-9:
            await self.j.write({"event": "skip", "slug": m.slug, "tf": m.tf, "side": s.name, "signal": signal_name,
                                "reason": "open_cap", "open_usd": round(sum(OPEN.values()), 2), "want_usd": usdc})
            log.warning("%s %s: %s пропуск — открыто $%.0f + $%.0f > MAX_OPEN_USD %.0f", m.slug, s.name, signal_name,
                        sum(OPEN.values()), usdc, Cfg.MAX_OPEN_USD)
            return
        # day stop optional via equity journal; CHAINS removed
        info = dict(event="signal", mode=mode, signal=signal_name, slug=m.slug, tf=m.tf, side=s.name,
                    el=round(now - m.start, 1), frac=round(frac, 3),
                    rem_s=round(m.end - now, 1), ask=round(s_ask, 4), cap_px=order_cap, usdc=usdc,
                    deposit=round(deposit(), 2),
                    depth=self.depth(s.name, order_cap), depth_cap=self.depth(s.name, order_cap), **(flt or {}))
        if Cfg.CONFIRM_DELAY_S > 0:                 # подтверждение: движение должно удержаться CONFIRM_DELAY_S секунд
            await asyncio.sleep(Cfg.CONFIRM_DELAY_S)
            cb, ca = self.side_bid(s.name), self.side_ask(s.name)
            why = None
            if cb is None or cb < Cfg.CONFIRM_MIN_BID - 1e-9:
                why = "no_confirm_bid"
            elif ca is None or ca > Cfg.CONFIRM_MAX_ASK + 1e-9:
                why = "no_confirm_ask"
            if why:
                await self.j.write({"event": "skip", "mode": mode, "slug": m.slug, "tf": m.tf, "side": s.name, "reason": why,
                                    "bid_c": None if cb is None else round(cb, 4), "ask_c": None if ca is None else round(ca, 4),
                                    "ask_sig": round(s_ask, 4), "delay_s": Cfg.CONFIRM_DELAY_S})
                log.info("%s %s: нет подтверждения через %.1fс (бид %s, аск %s; нужно бид >= %.2f, аск <= %.2f) — пропуск",
                         m.slug, s.name, Cfg.CONFIRM_DELAY_S, None if cb is None else round(cb, 3),
                         None if ca is None else round(ca, 3), Cfg.CONFIRM_MIN_BID, Cfg.CONFIRM_MAX_ASK)
                return
            info.update(confirm_bid=round(cb, 4), confirm_ask=round(ca, 4), confirm_delay_s=Cfg.CONFIRM_DELAY_S)
        t_sig = time.time()
        deadline = t_sig + Cfg.FILL_TIMEOUT_S
        tries = 0
        logged = False
        while time.time() < deadline and m.end - time.time() > Cfg.END_GUARD_S / 2:
            ask = self.side_ask(s.name)
            if ask is None or ask > order_cap + 1e-9:
                await asyncio.sleep(Cfg.RETRY_S / 4)
                continue
            tries += 1
            if not self.clob.enabled:
                px = ask
                sh = usdc / px
                fill_fee = Cfg.FEE_RATE * px * (1 - px) * sh + Cfg.BUILDER_FEE * usdc
                s.usdc += usdc
                s.shares += sh
                s.fee += fill_fee
                s.fills.append(dict(signal=signal_name, usdc=usdc, shares=sh, fee=fill_fee))
                OPEN[(m.slug, signal_name)] = OPEN.get((m.slug, signal_name), 0.0) + usdc
                if Cfg.HEDGE_LEVELS:
                    spawn(self.place_hedges(s))
                await self.j.write(info)
                await self.j.write({"event": "fill", "slug": m.slug, "side": s.name, "usdc": usdc, "shares": round(sh, 4),
                                    "avg_px": round(px, 4), "ask_sig": round(s_ask, 4), "slip": round(px - s_ask, 4),
                                    "fee": round(fill_fee, 4), "fee_builder": round(Cfg.BUILDER_FEE * usdc, 4),
                                    "signal": signal_name, "paper": True, "try": tries})
                log.warning("%s %s: сигнал %s, аск %.3f на %.0f%% окна → куплено (бумага) $%.0f",
                            m.slug, s.name, signal_name, px, frac * 100, usdc)
                if Cfg.ADD_LEVELS:
                    spawn(self.place_adds(s, usdc))
                return
            signed = None
            if tries == 1 and s.presigned is not None and s.presign_key == (usdc, order_cap, m.tick):
                signed, s.presigned = s.presigned, None
            t_pre = time.time()
            r = await asyncio.to_thread(self.clob.buy, m.tokens[s.name], usdc, order_cap, m.tick, signed)
            lat = round((time.time() - t_sig) * 1000)
            r["ws_to_submit_ms"] = round((t_pre - now) * 1000)     # от прихода WS-сообщения до передачи в поток
            if not logged:                          # журнал — после первой отправки, чтобы не терять время
                await self.j.write(info)
                log.warning("%s %s: сигнал %s, аск %.3f на %.0f%% окна (%.0fс до конца) → $%.0f",
                            m.slug, s.name, signal_name, s_ask, frac * 100, m.end - now, usdc)
                logged = True
            await self.j.write({"event": "take", "slug": m.slug, "side": s.name, "try": tries, "presigned": signed is not None,
                                "latency_ms": lat, **r})
            if r.get("ok"):
                fill_usdc, fill_shares = float(r["usdc"]), float(r["shares"])
                s.usdc += fill_usdc
                s.shares += fill_shares
                if Cfg.HEDGE_LEVELS:                 # сразу, до записи в журнал
                    spawn(self.place_hedges(s))
                px = fill_usdc / fill_shares if fill_shares else order_cap
                fill_fee = Cfg.FEE_RATE * px * (1 - px) * fill_shares + Cfg.BUILDER_FEE * fill_usdc
                s.fee += fill_fee
                s.fills.append(dict(signal=signal_name, usdc=fill_usdc, shares=fill_shares, fee=fill_fee))
                OPEN[(m.slug, signal_name)] = OPEN.get((m.slug, signal_name), 0.0) + fill_usdc
                await self.j.write({"event": "fill", "slug": m.slug, "side": s.name, "usdc": round(fill_usdc, 4),
                                    "shares": round(fill_shares, 4), "avg_px": round(px, 4), "ask_sig": round(s_ask, 4),
                                    "slip": round(px - s_ask, 4), "ask_now": self.side_ask(s.name), "fee": round(fill_fee, 4), "fee_builder": round(Cfg.BUILDER_FEE * fill_usdc, 4),
                                    "signal": signal_name, "paper": False, "try": tries, "latency_ms": lat})
                log.warning("%s %s: куплено %.2f долей за $%.2f (ср. %.3f), %d мс", m.slug, s.name, fill_shares, fill_usdc, px, lat)
                if Cfg.ADD_LEVELS:
                    spawn(self.place_adds(s, fill_usdc))
                return
            if r.get("unknown"):
                log.error("%s %s: исход ордера неизвестен (%s) — повтор не делаю", m.slug, s.name, r.get("err"))
                return
            await asyncio.sleep(Cfg.RETRY_S / 4)
        if not logged:
            await self.j.write(info)
        await self.j.write({"event": "no_fill", "slug": m.slug, "side": s.name, "tries": tries,
                            "signal": signal_name, "ask_now": self.side_ask(s.name), "cap_px": order_cap})
        log.info("%s %s: %s не налилось за %.0fс (аск выше %.2f)", m.slug, s.name, signal_name,
                 Cfg.FILL_TIMEOUT_S, order_cap)

    def book_winner(self) -> Optional[str]:
        return book_winner_tail(self.tail, self.m.end)

    async def place_adds(self, s: SideState, base_usdc: Optional[float] = None) -> None:
        """Лимитки-докупки по уровням ADD_LEVELS на ADD_SIZE × USDC основного налива."""
        m = self.m
        if m.end - time.time() <= Cfg.ADD_CANCEL_BEFORE_S + 0.5:
            return
        exp = int(max(m.end + Cfg.GTD_PAD_S, time.time() + Cfg.GTD_MIN_S))
        base = (s.usdc if base_usdc is None else base_usdc) * Cfg.ADD_SIZE
        for lv in Cfg.ADD_LEVELS:
            px = round(math.floor(lv / float(m.tick) + 1e-9) * float(m.tick), 4)
            sh = math.floor(base / px * 100) / 100
            if sh < Cfg.MIN_SHARES or sh * px < Cfg.MIN_USDC:
                sh = max(Cfg.MIN_SHARES, math.ceil(Cfg.MIN_USDC / px * 100) / 100)
            ad = {"px": px, "shares": sh, "oid": None, "matched": 0.0, "t": time.time()}
            s.adds.append(ad)
            if not self.clob.enabled:
                ad["oid"] = f"paper-{m.slug}-{s.name}-{px}"
                await self.j.write({"event": "add_order", "slug": m.slug, "side": s.name, "px": px, "shares": sh,
                                    "usdc": round(sh * px, 4), "paper": True, "expiration": exp})
                continue
            r = await asyncio.to_thread(self.clob.place, m.tokens[s.name], px, sh, m.tick, exp)
            await self.j.write({"event": "add_order", "slug": m.slug, "side": s.name, "px": px, "shares": sh,
                                "usdc": round(sh * px, 4), "paper": False, "expiration": exp, **r})
            if r.get("ok"):
                ad["oid"] = r["id"]
                log.warning("%s %s: докупка-лимитка %.2f × %.2f поставлена, id %s", m.slug, s.name, px, sh, r["id"][:14])
            else:
                log.error("%s %s: докупка %.2f не встала%s: %s", m.slug, s.name, px,
                          " (исход неизвестен!)" if r.get("unknown") else "", r.get("err"))
        if self.adds_task is None:
            self.adds_task = spawn(self.close_adds())

    async def place_hedges(self, s: SideState) -> None:
        """Сразу после налива: GTD BUY обратного исхода по всем HEDGE_LEVELS одновременно, по HEDGE_USDC $."""
        m = self.m
        if m.end - time.time() <= 0.3:
            return
        opp = "Down" if s.name == "Up" else "Up"
        exp = int(max(m.end + Cfg.GTD_PAD_S, time.time() + Cfg.GTD_MIN_S))
        tick = float(m.tick)
        hs = []
        for lv in Cfg.HEDGE_LEVELS:
            px = round(max(tick, math.floor(lv / tick + 1e-9) * tick), 4)
            sh = math.floor(Cfg.HEDGE_USDC / px * 100) / 100
            if sh < Cfg.MIN_SHARES or sh * px < Cfg.MIN_USDC - 1e-9:
                sh = max(Cfg.MIN_SHARES, math.ceil(Cfg.MIN_USDC / px * 100) / 100)
            hd = {"side": opp, "px": px, "shares": sh, "oid": None, "matched": 0.0, "t": time.time()}
            s.hedges.append(hd)
            hs.append(hd)
        if not self.clob.enabled:
            for hd in hs:
                hd["oid"] = f"paper-{m.slug}-{opp}-{hd['px']}"
            for hd in hs:
                await self.j.write({"event": "hedge_order", "slug": m.slug, "main_side": s.name, "side": opp,
                                    "px": hd["px"], "shares": hd["shares"], "usdc": round(hd["shares"] * hd["px"], 4),
                                    "paper": True, "expiration": exp})
            log.warning("%s: страховочные лимитки %s по %s поставлены (бумага)", m.slug, opp,
                        ", ".join(f"{hd['px']:g}" for hd in hs))
            return
        tok = m.tokens[opp]
        rs = await asyncio.gather(*[asyncio.to_thread(self.clob.place, tok, hd["px"], hd["shares"], m.tick, exp) for hd in hs],
                                  return_exceptions=True)
        for hd, r in zip(hs, rs):
            if isinstance(r, Exception):
                r = {"ok": False, "unknown": True, "err": str(r)[:200]}
            if r.get("ok"):
                hd["oid"] = r["id"]
            await self.j.write({"event": "hedge_order", "slug": m.slug, "main_side": s.name, "side": opp, "px": hd["px"],
                                "shares": hd["shares"], "usdc": round(hd["shares"] * hd["px"], 4), "paper": False,
                                "expiration": exp, "lag_ms": round((time.time() - hd["t"]) * 1000),
                                **{k: v for k, v in r.items() if k != "resp"}})
            if r.get("ok"):
                log.warning("%s: страховка %s %.2f × %.2f поставлена, id %s", m.slug, opp, hd["px"], hd["shares"], r["id"][:14])
            else:
                log.error("%s: страховка %s %.2f не встала%s: %s", m.slug, opp, hd["px"],
                          " (исход неизвестен!)" if r.get("unknown") else "", r.get("err"))

    async def close_hedges(self) -> None:
        """После конца окна: снять страховки по id (HEDGE_CANCEL_AT_END) и узнать, сколько налилось."""
        m = self.m
        for s in self.sides.values():
            for hd in s.hedges:
                if not hd.get("oid"):
                    continue
                if not self.clob.enabled:
                    hd["matched"] = hd["shares"] if hd.get("paper_filled") else 0.0
                else:
                    ok = None
                    if Cfg.HEDGE_CANCEL_AT_END:
                        ok = await asyncio.to_thread(self.clob.cancel, hd["oid"])
                    o = await asyncio.to_thread(self.clob.order, hd["oid"]) or {}
                    hd["matched"] = _num(o, "size_matched", "sizeMatched") or 0.0
                    if Cfg.HEDGE_CANCEL_AT_END and not ok and str(o.get("status") or "").upper() in ("LIVE", "OPEN"):
                        ok = await asyncio.to_thread(self.clob.cancel, hd["oid"])
                    await self.j.write({"event": "hedge_cancel" if Cfg.HEDGE_CANCEL_AT_END else "hedge_check", "slug": m.slug,
                                        "side": hd["side"], "px": hd["px"], "id": hd["oid"], "ok": ok, "status": o.get("status")})
                await self.j.write({"event": "hedge_fill" if hd["matched"] > 0 else "hedge_no_fill", "slug": m.slug,
                                    "side": hd["side"], "px": hd["px"], "shares": round(hd["matched"], 4),
                                    "usdc": round(hd["matched"] * hd["px"], 4), "paper": not self.clob.enabled})

    async def settle_hedges(self, w: str, src: str, fix: bool = False) -> None:
        """Итог страховок отдельно от основы (в депозит/компаундинг не входит)."""
        for s in self.sides.values():
            for hd in s.hedges:
                if hd["matched"] <= 0:
                    continue
                won = hd["side"] == w
                pnl = (hd["matched"] if won else 0.0) - hd["matched"] * hd["px"]
                await self.j.write({"event": "hedge_resolved_fix" if fix else "hedge_resolved", "slug": self.m.slug,
                                    "main_side": s.name, "side": hd["side"], "px": hd["px"], "shares": round(hd["matched"], 4),
                                    "usdc": round(hd["matched"] * hd["px"], 4), "winner": w, "source": src, "won": won,
                                    "pnl": round(pnl, 4), "paper": not self.clob.enabled})
                log.warning("%s страховка %s %.2f: победил %s → %+.2f", self.m.slug, hd["side"], hd["px"], w, pnl)

    async def close_adds(self) -> None:
        """За ADD_CANCEL_BEFORE_S до конца: снять лимитки по id и учесть наливы в позиции."""
        m = self.m
        await asyncio.sleep(max(0.0, m.end - Cfg.ADD_CANCEL_BEFORE_S - time.time()))
        for s in self.sides.values():
            for ad in s.adds:
                if not ad.get("oid"):
                    continue
                if not self.clob.enabled:
                    ad["matched"] = ad["shares"] if ad.get("paper_filled") else 0.0
                else:
                    ok = await asyncio.to_thread(self.clob.cancel, ad["oid"])
                    o = await asyncio.to_thread(self.clob.order, ad["oid"]) or {}
                    ad["matched"] = _num(o, "size_matched", "sizeMatched") or 0.0
                    if not ok and str(o.get("status") or "").upper() in ("LIVE", "OPEN"):
                        ok = await asyncio.to_thread(self.clob.cancel, ad["oid"])
                        log.error("%s %s: докупка %s — повторная отмена: %s", m.slug, s.name, ad["oid"][:12], ok)
                    await self.j.write({"event": "add_cancel", "slug": m.slug, "side": s.name, "id": ad["oid"], "ok": ok,
                                        "status": o.get("status")})
                if ad["matched"] > 0:
                    u = ad["matched"] * ad["px"]
                    s.add_usdc += u
                    s.add_shares += ad["matched"]
                    s.usdc += u                       # мейкер — без комиссии
                    s.shares += ad["matched"]
                await self.j.write({"event": "add_fill" if ad["matched"] > 0 else "add_no_fill", "slug": m.slug,
                                    "side": s.name, "px": ad["px"], "shares": round(ad["matched"], 4),
                                    "usdc": round(ad["matched"] * ad["px"], 4), "paper": not self.clob.enabled})

    async def finish(self, gamma: Gamma) -> None:
        m = self.m
        await asyncio.sleep(max(0.0, m.end + 1 - time.time()))
        if self.adds_task is not None:
            try:
                await asyncio.wait_for(asyncio.shield(self.adds_task), timeout=60)
            except Exception as e:
                log.error("%s: докупки — %s", m.slug, e)
        pos = [s for s in self.sides.values() if s.shares > 0]
        if not pos and not (Cfg.AFTER_WIN_ONLY and self.observe_signals):
            await self.write_path(self.book_winner(), "book")
            return
        if any(s.hedges for s in pos):
            try:
                await self.close_hedges()
            except Exception as e:
                log.error("%s: страховки — %s", m.slug, e)
        # Active positions may resolve from the book; Gamma verifies book outcomes in background.
        need_w = bool(pos) or bool(self.observe_signals)
        w = self.book_winner() if Cfg.RESOLVE_BY_BOOK and need_w else None
        src = "book" if w else "gamma"
        if not w and need_w:
            src = "gamma"
            if Cfg.RESOLVE_BY_BOOK and pos:
                log.info("%s: книга в последние %.0f с не дала бид >= %.2f — исход жду от gamma",
                         m.slug, Cfg.BOOK_HOLD_S, Cfg.BOOK_WIN_PX)
            await asyncio.sleep(Cfg.RESOLVE_DELAY_S)
            deadline = time.time() + Cfg.RESOLVE_TIMEOUT_S
            while time.time() < deadline and not w:
                w = await asyncio.to_thread(gamma.winner, m.slug)
                if not w:
                    await asyncio.sleep(30)
            if not w:
                await self.j.write({"event": "unresolved", "slug": m.slug})
                log.error("%s: исход не получен", m.slug)
                await self.write_path(None, "none")
                return
        for s in pos:
            await self._settle(s, w, src)
        # наблюдения без ставки (AFTER_WIN_ONLY): фиксируем исход, чтобы вооружить следующий вход
        if self.observe_signals:
            for sig, side in self.observe_signals:
                won = (side == w)
                if LADDERS is not None:
                    LADDERS.observe(sig, won)
                    await self.j.write({"event": "observe", "slug": m.slug, "signal": sig, "side": side,
                                        "winner": w, "won": won, "source": src,
                                        "armed": LADDERS.is_armed(sig)})
                    log.info("%s observe %s %s → %s armed=%s", m.slug, sig, side,
                             "WIN" if won else "loss", LADDERS.is_armed(sig))
        await self.settle_hedges(w, src)
        await self.write_path(w, src)
        if src == "book":
            spawn(self._verify(gamma, w, pos))

    async def write_path(self, w: Optional[str], src: str) -> None:
        if not Cfg.PATH_LOG:
            return
        b, a = list(self.path_b), list(self.path_a)
        for i in range(1, len(b)):
            if b[i] is None and a[i] is None:
                b[i], a[i] = b[i - 1], a[i - 1]
        await _path_journal().write({"slug": self.m.slug, "asset": self.m.asset, "start": self.m.start, "winner": w,
                                     "source": src, "bid": [None if x is None else round(x, 4) for x in b],
                                     "ask": [None if x is None else round(x, 4) for x in a]})

    @staticmethod
    def _fills(s: SideState) -> List[dict]:
        return s.fills if s.fills else [dict(signal="", usdc=s.usdc, shares=s.shares, fee=s.fee)]

    async def _settle(self, s: SideState, w: str, src: str, fix: bool = False) -> None:
        won = s.name == w
        for f in self._fills(s):
            pnl = (f["shares"] if won else 0.0) - f["usdc"] - f["fee"]
            if not fix:
                self.stats.add(won, f["usdc"], pnl)
            sig = f.get("signal", "")
            if sig and LADDERS is not None:
                OPEN.pop((self.m.slug, sig), None)
                li = LADDERS.resolve(sig, won, float(f.get("px") or 0.5))
                spawn(self.j.write({"event": "ladder", "slug": self.m.slug, "signal": sig, "won": won,
                                    "event_l": li.get("event"), "cycle_net": li.get("cycle_net"),
                                    "pocket": li.get("pocket"), "initial": li.get("initial"),
                                    "streak": li.get("streak"), "next_stake": li.get("next_stake")}))
                log.info("%s ladder %s %s cycle_net=%s next=$%s",
                         self.m.slug, sig, li.get("event"), li.get("cycle_net"), li.get("next_stake"))
            await self.j.write({"event": "resolved_fix" if fix else "resolved", "slug": self.m.slug, "side": s.name,
                                "signal": sig, "winner": w, "source": src, "won": won, "usdc": round(f["usdc"], 4),
                                "shares": round(f["shares"], 4), "fee": round(f["fee"], 4), "pnl": round(pnl, 4),
                                "paper": not self.clob.enabled})
            log.warning("%s %s %s [%s]: победил %s (%s) → %s %+.2f | %s | следующая ставка лестницы $%s",
                        "ИСПРАВЛЕНИЕ" if fix else "РЕЗОЛВ", self.m.slug, s.name, sig or "-", w, src,
                        "WIN" if won else "loss", pnl, self.stats.line(),
                        f"{ladder_stake(sig):.2f}" if sig else "-")

    async def _verify(self, gamma: Gamma, book_w: str, pos) -> None:
        await asyncio.sleep(Cfg.RESOLVE_DELAY_S)
        deadline = time.time() + Cfg.RESOLVE_TIMEOUT_S
        g = None
        while time.time() < deadline and not g:
            g = await asyncio.to_thread(gamma.winner, self.m.slug)
            if not g:
                await asyncio.sleep(60)
        await self.j.write({"event": "gamma_check", "slug": self.m.slug, "book": book_w, "gamma": g,
                            "match": (g == book_w) if g else None})
        if g and g != book_w:
            for s in pos:
                won_old = s.name == book_w
                for f in self._fills(s):
                    pnl_old = (f["shares"] if won_old else 0.0) - f["usdc"] - f["fee"]
                    pnl_new = (f["shares"] if s.name == g else 0.0) - f["usdc"] - f["fee"]
                    self.stats.fix(pnl_new - pnl_old, s.name == g, won_old)
                await self._settle(s, g, "gamma", fix=True)
            await self.settle_hedges(g, "gamma", fix=True)


class Stats:
    def __init__(self):
        self.n = self.w = 0
        self.usd = self.pnl = 0.0

    def add(self, won, usd, pnl):
        self.n += 1
        self.w += int(bool(won))
        self.usd += usd
        self.pnl += pnl

    def fix(self, dpnl, won_new, won_old):
        self.pnl += dpnl
        self.w += int(won_new) - int(won_old)

    def line(self) -> str:
        wr = self.w / self.n if self.n else 0
        return f"сессия: сделок {self.n}, побед {self.w} ({wr:.0%}), вложено ${self.usd:.2f}, P&L ${self.pnl:+.2f}"



def _fnum(v) -> Optional[float]:
    try:
        return None if v in (None, "") else float(v)
    except (TypeError, ValueError):
        return None


def _best(levels, pick) -> Optional[float]:
    best = None
    for lv in levels or []:
        try:
            p, sz = float(lv["price"]), float(lv.get("size", 0) or 0)
        except (KeyError, TypeError, ValueError):
            continue
        if sz > 0:
            best = p if best is None else pick(best, p)
    return best


def handle(raw, eng: Engine, now: float) -> None:
    if isinstance(raw, bytes):
        raw = raw.decode("utf-8", "ignore")
    if not raw or raw.strip() in ("PING", "PONG"):
        return
    try:
        msg = json.loads(raw)
    except Exception:
        return
    for ev in (msg if isinstance(msg, list) else [msg]):
        if not isinstance(ev, dict):
            continue
        et = ev.get("event_type")
        if et == "book":
            eng.set_book(ev.get("asset_id"), ev.get("bids"), ev.get("asks"))
            eng.on_quote(ev.get("asset_id"), _best(ev.get("bids"), max), _best(ev.get("asks"), min), now)
        elif et == "price_change":
            for ch in ev.get("price_changes") or []:
                p, sz = _fnum(ch.get("price")), _fnum(ch.get("size"))
                if p is not None and sz is not None and ch.get("side"):
                    eng.on_levels(ch.get("asset_id"), str(ch.get("side")).upper(), p, sz)
                if "best_bid" in ch or "best_ask" in ch:
                    eng.on_quote(ch.get("asset_id"), _fnum(ch.get("best_bid")), _fnum(ch.get("best_ask")), now)
        elif et == "best_bid_ask":
            eng.on_quote(ev.get("asset_id"), _fnum(ev.get("best_bid")), _fnum(ev.get("best_ask")), now)
        elif et == "tick_size_change" and ev.get("new_tick_size"):
            eng.m.tick = str(ev["new_tick_size"])
    eng.snap(now)


_PATH_J: Optional[Journal] = None


def _path_journal() -> Journal:
    global _PATH_J
    if _PATH_J is None:
        _PATH_J = Journal(Cfg.PATH_LOG)
    return _PATH_J


async def watch(eng: Engine, gamma: Gamma, stop: asyncio.Event) -> None:
    m = eng.m
    fin = spawn(eng.finish(gamma))
    spawn(eng.sec_loop())
    toks = list(m.tokens.values())
    log.info("слежу за %s до %s", m.slug, time.strftime("%H:%M:%S", time.gmtime(m.end)))
    while not stop.is_set() and time.time() < m.end:
        try:
            async with websockets.connect(Cfg.WS_URL, ping_interval=None, close_timeout=5, max_size=2 ** 23) as ws:
                await ws.send(json.dumps({"assets_ids": toks, "type": "market"}))
                pinger = spawn(_pinger(ws, stop, 10.0, m.end))
                last = time.time()
                try:
                    while not stop.is_set() and time.time() < m.end:
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=max(1.0, min(Cfg.WS_STALE_S, m.end - time.time())))
                        except asyncio.TimeoutError:
                            if time.time() - last > Cfg.WS_STALE_S:
                                log.warning("%s: книга молчит, переподключаюсь", m.slug)
                                break
                            continue
                        last = time.time()
                        handle(raw, eng, last)
                finally:
                    pinger.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("%s WS: %s", m.slug, e)
            await asyncio.sleep(1.0)
    try:
        await fin
    except Exception as e:
        log.error("%s завершение: %s", m.slug, e)


# ════════════════════════════════════════════════════════════════ main

async def main() -> None:
    logging.basicConfig(level=getattr(logging, Cfg.LOG_LEVEL.upper(), logging.INFO),
                        format="%(asctime)s %(levelname)-7s %(message)s", datefmt="%H:%M:%S")
    log.info("конфиг: %s", ENV_FILE_USED or "файл не найден — умолчания")
    run_mode = "PAPER — реальные ордера отключены" if Cfg.PAPER else "LIVE — реальные ордера включены"
    log.warning("РЕЖИМ: %s (переключатель только PAPER)", run_mode)
    global EQUITY
    EQUITY = Equity()
    if Cfg.COMPOUND:
        EQUITY.load(Path(Cfg.JOURNAL))
    global LADDERS
    _lv = {s.name: max(2, min(getattr(s, "max_level", 5), getattr(Cfg, "LADDER_MAX_CAP", 10))) for s in SIGNALS}
    for _part in (getattr(Cfg, "LADDER_MAX", "") or "").replace(" ", "").split(","):
        if ":" in _part:
            _k, _v = _part.split(":", 1)
            if _k in _lv:
                try: _lv[_k] = max(2, min(int(float(_v)), getattr(Cfg, "LADDER_MAX_CAP", 10)))
                except ValueError: pass
    LADDERS = LadderBook(getattr(Cfg, "LADDER_STATE", "ladder_state.json"), getattr(Cfg, "LADDER_UNIT", 5.0), _lv)
    log.warning("LADDER unit=$%s signals=%d", getattr(Cfg, "LADDER_UNIT", 5), len(_lv))
    log.info("%s", LADDERS.line())
    log.warning("ЛЕСТНИЦА unit=$%g after-win risk=init/цикл", getattr(Cfg, "LADDER_UNIT", 5.0))
    log.warning("%s", LADDERS.line() if LADDERS else "—")
    if Cfg.USE_Z_FAV:
        log.warning("ФИЛЬТР z_fav < %g (Binance residual): серии underdog; USE_Z_FAV=false чтобы выкл",
                    Cfg.Z_FAV_MAX)
    else:
        log.info("фильтр z_fav выключен")
    for s in SIGNALS:
        ml = LADDERS.ladders[s.name].max_level if (LADDERS is not None and s.name in LADDERS.ladders) else getattr(s, "max_level", 5)
        log.info("  %s tf=%dm t=%.0f%% %s ask=[%.2f,%.2f) ladder L=2..%d init=$%.0f",
                 s.name, s.tf, s.fraction * 100, s.kind, s.price_lo, s.price_hi, ml,
                 getattr(Cfg, "LADDER_UNIT", 5.0) * max(0, ml - 1))
        if s.t1 > 0:
            log.info("    path: %.0f%% mv→L [%g,%g) bp → %.0f%% [%g,%g) bp ask [%.2f,%.2f)",
                     s.t1 * 100, s.mv1_lo, s.mv1_hi, s.fraction * 100, s.mv2_lo, s.mv2_hi, s.price_lo, s.price_hi)
    log.warning("ladder start: %s; stake_cap %s",
                "after observed win" if Cfg.LADDER_WAIT_WIN else "immediate (no wait)",
                f"${Cfg.LADDER_STAKE_CAP:g}" if Cfg.LADDER_STAKE_CAP > 0 else "off")
    log.info("предохранители: открыто <= $%g, дневной стоп $%g (0 = выкл); потолок цены %.2f",
             Cfg.MAX_OPEN_USD, Cfg.DAY_STOP_USD, min(0.99, Cfg.SIGNAL_MAX_PX))
    log.info("исход по книге: %s", f"бид победителя >= {Cfg.BOOK_WIN_PX:g} все последние {Cfg.BOOK_HOLD_S:g} с, "
             "иначе gamma; gamma — сверка" if Cfg.RESOLVE_BY_BOOK else "выкл — только gamma")
    stop = asyncio.Event()
    try:
        import signal as _sig
        loop = asyncio.get_running_loop()
        for sg in (_sig.SIGINT, _sig.SIGTERM):
            loop.add_signal_handler(sg, stop.set)
    except Exception:
        pass
    log.warning("%d сигналов активны; PAPER=%s%s",
                len(SIGNALS), Cfg.PAPER, f" | путь книги → {Cfg.PATH_LOG}" if Cfg.PATH_LOG else "")
    log.info("страховка: %s", (f"BUY обратного исхода по {', '.join(f'{x:g}' for x in Cfg.HEDGE_LEVELS)} на ${Cfg.HEDGE_USDC:g} "
             f"каждая сразу после налива, " + ("снятие по id после конца окна" if Cfg.HEDGE_CANCEL_AT_END else "живут до срока GTD"))
             if Cfg.HEDGE_LEVELS else "выкл")
    log.info("докупки: %s", (", ".join(f"{x:g}" for x in Cfg.ADD_LEVELS) + f" × {Cfg.ADD_SIZE:g} основного налива, "
             f"снятие за {Cfg.ADD_CANCEL_BEFORE_S:g} с до конца") if Cfg.ADD_LEVELS else "выкл")
    clob = Clob()
    global BN
    BN = Binance("BTCUSDT")
    spawn(BN.run(stop))
    gamma, j, stats = Gamma(), Journal(Cfg.JOURNAL), Stats()
    seen: Dict[str, asyncio.Task] = {}
    while not stop.is_set():
        now = time.time()
        for tf in Cfg.TFS:
            L = tf * 60
            cur = int(now // L) * L
            for start in (cur, cur + L):
                if start + L <= now or start > now + 60:
                    continue
                for a in Cfg.ASSETS:
                    slug = f"{a}-updown-{tf}m-{start}"
                    if slug in seen:
                        continue
                    mk = await asyncio.to_thread(gamma.market, a, tf, start)
                    if mk is None:
                        continue
                    seen[slug] = spawn(watch(Engine(mk, clob, j, stats), gamma, stop))
        for slug in [s for s, t in seen.items() if t.done() and int(s.rsplit("-", 1)[1]) < now - 7200]:
            seen.pop(slug, None)
        try:
            await asyncio.wait_for(stop.wait(), timeout=5)
        except asyncio.TimeoutError:
            pass
    log.info("останавливаюсь. %s", stats.line())


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        pass
