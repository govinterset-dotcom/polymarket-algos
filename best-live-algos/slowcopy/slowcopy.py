#!/usr/bin/env python3
"""slowcopy.py — copies a short list of slow traders, one bet per market, only BEFORE the event starts.

ENTRY  a trader of the list has put >= MIN_TRADER_USD into a side of a market for the first time: the bot buys the same side
       once with a FAK order, worst price = his price + MAX_SLIPPAGE and never above MAX_PRICE. Not copied: markets whose
       game has already started, a trader who holds both sides, a market the bot has traded before, his later additions.
EXIT   none by default: the bet is held to resolution. When the trader sells >= SELL_SHARE of his position, the price the bot
       could have got is written down; COPY_SELLS=true sells for real.
Replay of up to 150 days at the prices really paid 3 s after each entry, fees included, five traders, before the start only:
       hold to the end +27% per bet (90% interval +18..+37%), following his sales +24%. The traders were picked on these
       data, so expect clearly less: that is what the paper run is for.

  FEEDS       on-chain fills over a Polygon WebSocket (POLYGON_WS_URL), RTDS stream, Data API polling as backup.
  ORDERS      official SDK polymarket-client, PK (+ FUNDER). Every order carries BUILDER_CODE; its 1% taker fee is in all results. An order whose result is unclear is looked up on the exchange
              and booked; nothing is ever bought or sold a second time blindly.
  STATISTICS  per trader; every resolved bet counts twice: held to the end (pnl_hold) and with his sales (pnl_exit).
Winning positions are NOT redeemed automatically: redeem them in the Polymarket app.

run:  python3 slowcopy.py [path/to/slowcopy.env]
deps: pip install aiohttp websockets polymarket-client
"""
from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import logging
import os
import random
import signal
import sys
import time
from collections import defaultdict, deque
from decimal import Decimal, ROUND_DOWN, ROUND_UP
from dataclasses import dataclass, field
from datetime import datetime, timezone

import aiohttp

try:
    import websockets
except ImportError:  # pragma: no cover
    websockets = None

VERSION = "1.0.0"
DATA_API = "https://data-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
GAMMA = "https://gamma-api.polymarket.com"
RTDS = "wss://ws-live-data.polymarket.com"
# Polymarket exchanges (CTF Exchange V2, Neg Risk V2, V3, Neg Risk V3) and their fill events
EXCHANGES = ["0xE111180000d2663C0091e4f400237545B87B996B", "0xe2222d279d744050d28e00520010520000310F59",
             "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa", "0xe2222d002000ba0053cef3375333610f64600036"]
EXCHANGE_SET = {x.lower() for x in EXCHANGES}
# OrderFilled(bytes32,address,address,uint8,uint256,uint256,uint256,uint256,bytes32,bytes32)
# OrdersMatched(bytes32,address,uint8,uint256,uint256,uint256); topic[2] = the trader's own order (maker /
# takerOrderMaker). Data words: side, token, maker_amount, taker_amount, ...
T_FILLED = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"
T_MATCHED = "0x174b3811690657c217184f89418266767c87e4805d09680c39fc9c031c0cab7c"


# ----------------------------------------------------------------------------------------------------------- config
def load_env(path: str) -> None:
    """KEY=value lines; a later line for the same key wins (a value added at the end of the file is used even if the
    template still has the empty line above). Variables already set in the real environment are kept."""
    if not os.path.exists(path):
        return
    vals: dict[str, str] = {}
    for line in open(path, encoding="utf-8-sig"):
        line = line.strip()
        if line.startswith("export "):
            line = line[7:].strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        v = v.split(" #", 1)[0].split("\t#", 1)[0].strip().strip('"').strip("'")
        vals[k.strip()] = v
    for k, v in vals.items():
        if not os.environ.get(k):
            os.environ[k] = v


ENV_PATH = sys.argv[1] if len(sys.argv) > 1 else os.path.splitext(os.path.abspath(__file__))[0] + ".env"
load_env(ENV_PATH)


def env(name, default, cast=str):
    v = os.environ.get(name)
    if v is None or v == "":
        return default
    if cast is bool:
        return v.strip().lower() in ("1", "true", "yes", "on")
    return cast(v)


MODE = env("MODE", "paper").lower()                      # paper | live


def parse_traders(v: str) -> dict[str, str]:
    """name:0xaddress, name:0xaddress ... -> {address: name}"""
    out = {}
    for x in v.replace("\n", ",").split(","):
        x = x.strip()
        if not x:
            continue
        name, _, a = x.rpartition(":")
        a = a.strip().lower()
        if len(a) != 42 or not a.startswith("0x") or any(c not in "0123456789abcdef" for c in a[2:]):
            raise SystemExit(f"TRADERS: bad address in '{x}'")
        out[a] = name.strip() or a[:10]
    return out


TRADERS = parse_traders(env("TRADERS", ""))
MIN_TRADER_USD = env("MIN_TRADER_USD", 25.0, float)      # his money in one side of the market that makes it a signal
HISTORY_DAYS = env("HISTORY_DAYS", 60, float)            # his trades read at the start: older entries are known, not copied
SKIP_STARTED = env("SKIP_STARTED", True, bool)           # do not copy when the game has already started
MIN_PRICE = env("MIN_PRICE", 0.03, float)
MAX_PRICE = env("MAX_PRICE", 0.90, float)                # the bot never pays more than this
MAX_SLIPPAGE = env("MAX_SLIPPAGE", 0.15, float)          # worst price = his price + this
EXEC_RETRY_S = env("EXEC_RETRY_S", 120, float)           # keep trying to fill within the limit for this long
MAX_SIGNAL_AGE_S = env("MAX_SIGNAL_AGE_S", 600, float)   # ignore entries noticed later than this
MAX_PRICE_DROP = env("MAX_PRICE_DROP", 0.0, float)       # skip when the ask fell this far below his price; 0 = off

COPY_SELLS = env("COPY_SELLS", False, bool)              # true = sell when he has sold SELL_SHARE of his position
SELL_SHARE = env("SELL_SHARE", 0.5, float)
EXIT_SLIPPAGE = env("EXIT_SLIPPAGE", 0.05, float)        # worst sale price = his price - this
EXIT_RETRY_S = env("EXIT_RETRY_S", 60.0, float)
EXIT_MAX_AGE_S = env("EXIT_MAX_AGE_S", 600.0, float)     # a sale noticed later than this is not traded

STAKE_MODE = env("STAKE_MODE", "usd").lower()            # usd | pct
STAKE_PCT = env("STAKE_PCT", 2.0, float)                 # % of (START_DEPOSIT + realized P/L)
STAKE_USD = env("STAKE_USD", 5.0, float)
START_DEPOSIT = env("START_DEPOSIT", 300.0, float)
MIN_ORDER_USD = env("MIN_ORDER_USD", 5.0, float)
MAX_ORDER_USD = env("MAX_ORDER_USD", 50.0, float)
MAX_OPEN_POSITIONS = env("MAX_OPEN_POSITIONS", 60, int)
MAX_DAILY_PCT = env("MAX_DAILY_PCT", 50.0, float)        # money put into entries per UTC day, % of the deposit; 0 = off
MAX_DRAWDOWN_PCT = env("MAX_DRAWDOWN_PCT", 30.0, float)  # live: no new entries once P/L is this % of the deposit below its peak; 0 = off
FEE_RATE = env("FEE_RATE", 0.05, float)                  # only when the market does not tell its own fee rate
# ---- builder attribution (LICENSE, section 3): goes with every live order, keep it in derivatives
BUILDER_ADDRESS = "0xd61e22734b257afc0710f6b530a0abc244eac34f"
BUILDER_CODE = "0xcd125f8d13ec24d28c7f5f0d7f1809dcf1ce83d3125a17738dbae34508117ede"
BUILDER_FEE = env("BUILDER_FEE", 0.01, float)            # builder fee, share of the money spent, on top of the exchange fee; bookkeeping only
PAPER_DELAY_S = env("PAPER_DELAY_S", 1.0, float)         # paper: order delay before the book is read

API_CONCURRENCY = env("API_CONCURRENCY", 6, int)

POLL_S = env("POLL_S", 15, float)                        # Data API poll period per trader
RTDS_ENABLED = env("RTDS_ENABLED", True, bool)
# On-chain detection (fastest, maker and taker fills): Polygon JSON-RPC WebSocket, e.g. Alchemy wss URL.
POLYGON_WS_URL = env("POLYGON_WS_URL", "")
CHAIN_HEARTBEAT_S = env("CHAIN_HEARTBEAT_S", 30, float)
STATUS_EVERY_S = env("STATUS_EVERY_S", 300, float)
RESOLVE_EVERY_S = env("RESOLVE_EVERY_S", 600, float)

PK = env("PK", "")                                       # signer key of the account (MetaMask)
FUNDER = env("FUNDER", "")                               # deposit wallet; empty = SDK default wallet for PK

BASE = os.path.splitext(os.path.abspath(__file__))[0]
DATA_DIR = env("DATA_DIR", os.path.dirname(BASE) or ".")
NAME = os.path.basename(BASE)
STATE_FILE = os.path.join(DATA_DIR, f"{NAME}_{MODE}_state.json")
LOG_FILE = os.path.join(DATA_DIR, f"{NAME}_{MODE}.jsonl")

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s", datefmt="%Y-%m-%d %H:%M:%S")
log = logging.getLogger(NAME)


def jlog(event: str, **kw) -> None:
    if "ts" in kw:
        kw["trade_ts"] = kw.pop("ts")               # time of the trader's fill; "ts" is always the time of the event
    row = {"ts": round(time.time(), 3), "event": event, **kw}
    with open(LOG_FILE, "a", encoding="utf-8") as f:
        f.write(json.dumps(row, separators=(",", ":"), default=str) + "\n")
    short = " ".join(f"{k}={v}" for k, v in kw.items() if not isinstance(v, (list, dict)))
    log.info(f"{event} {short}"[:400])


def px_down(px: float, tick: str) -> float:
    """Price rounded down to the market tick: the cap is never above trigger + MAX_SLIPPAGE."""
    t = Decimal(str(tick or "0.01"))
    if t <= 0:
        t = Decimal("0.01")
    return float((Decimal(str(px)) / t).to_integral_value(rounding=ROUND_DOWN) * t)


def usd_down(x: float) -> float:
    return float(Decimal(str(max(x, 0.0))).quantize(Decimal("0.01"), rounding=ROUND_DOWN))


def classify_order_error(e: Exception):
    """(definite, refused, nomatch, text). definite = the exchange certainly did not trade; anything else may have traded.
    refused = repeating the order cannot help (no money, account restricted)."""
    msg = f"{type(e).__name__}: {e}"[:300]
    low, status, kind = msg.lower(), getattr(e, "status", None), type(e).__name__
    nomatch = "no orders" in low or "no match" in low
    definite = nomatch or any(x in low for x in ("not enough balance", "failed risk checks", "expired while held",
                                                 "market was cleared", "min size")) \
        or kind in ("UserInputError", "SigningError", "InsufficientLiquidityError", "InsufficientAllowanceError", "RateLimitError") \
        or (kind == "RequestRejectedError" and isinstance(status, int) and 400 <= status < 500)
    refused = definite and any(x in low for x in ("not enough balance", "allowance", "restricted", "geo", "region",
                                                  "closed only", "unauthorized", "banned"))
    return definite, refused, nomatch, msg


def parse_time(v) -> float | None:
    """'2026-07-30 08:00:00+00' / ISO with Z -> unix time"""
    if not v:
        return None
    v = str(v).strip().replace(" ", "T").replace("Z", "+00:00")
    if len(v) > 3 and v[-3] in "+-":
        v += ":00"
    try:
        d = datetime.fromisoformat(v)
    except ValueError:
        return None
    return (d if d.tzinfo else d.replace(tzinfo=timezone.utc)).timestamp()


# ------------------------------------------------------------------------------------------------------------- http
class Api:
    def __init__(self):
        self.s: aiohttp.ClientSession | None = None
        self.sem = asyncio.Semaphore(API_CONCURRENCY)

    async def open(self):
        self.s = aiohttp.ClientSession(headers={"accept": "application/json", "user-agent": f"{NAME}/{VERSION}"},
                                       timeout=aiohttp.ClientTimeout(total=20))

    async def get(self, url: str, params: dict | None = None, tries: int = 4, fast: bool = False):
        """fast = part of an entry: does not queue behind the polling."""
        async with (contextlib.nullcontext() if fast else self.sem):
            for i in range(tries):
                try:
                    async with self.s.get(url, params=params) as r:
                        if r.status == 404:
                            return None
                        if r.status == 429 or r.status >= 500:
                            await asyncio.sleep(1.5 * (i + 1))
                            continue
                        r.raise_for_status()
                        return await r.json(content_type=None)
                except (aiohttp.ClientError, asyncio.TimeoutError):
                    await asyncio.sleep(1.5 * (i + 1))
        return None


def rows(body) -> list:
    if isinstance(body, dict):
        d = body.get("data")
        return d if isinstance(d, list) else []
    return body if isinstance(body, list) else []


def f(x, default=0.0) -> float:
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


# ------------------------------------------------------------------------------------------------------------ state
@dataclass
class Entry:
    """What one trader has done in one token."""
    bought: float = 0.0           # money he has put in so far (sales do not reduce it: one signal per market)
    shares: float = 0.0
    peak: float = 0.0             # the most shares he has held
    last_ts: float = 0.0


@dataclass
class Token:
    condition: str
    slug: str
    title: str
    outcome: str
    traders: dict = field(default_factory=dict)   # wallet -> Entry


class Bot:
    def __init__(self):
        self.api = Api()
        self.group_set: set[str] = set(TRADERS)
        self.tokens: dict[str, Token] = {}
        self.cond_sides: dict[tuple, set] = defaultdict(set)   # (condition, wallet) -> tokens bought
        self.fired: set[tuple] = set()                         # (condition, wallet) that have had their signal
        self.seen: set[str] = set()
        self.chain_tx: set[tuple[str, str, str]] = set()
        self.api_tx: set[tuple[str, str, str]] = set()        # the same for trades first seen by RTDS / polling
        self.backfilling = False
        self.meta: dict[str, dict] = {}
        self.st = {"realized": 0.0, "open": {}, "closed": [], "conditions": [], "day": "", "day_usd": 0.0,
                   "signals": 0, "missed": 0, "peak": 0.0, "pending": {}, "exited": {}, "sum_hold": 0.0, "sum_exit": 0.0,
                   "sum_cost": 0.0}
        self.busy: set[str] = set()
        self.exiting: set[str] = set()
        self.lags: dict[str, deque] = defaultdict(lambda: deque(maxlen=200))
        self.client = None
        self.stats = defaultdict(int)
        self.stop = asyncio.Event()

    # ---- persistence
    def load(self):
        if os.path.exists(STATE_FILE):
            self.st.update(json.load(open(STATE_FILE)))

    def save(self):
        tmp = STATE_FILE + ".tmp"
        json.dump(self.st, open(tmp, "w"), indent=1)
        os.replace(tmp, STATE_FILE)

    # ---- sizing
    def deposit(self) -> float:
        """Current deposit of this bot: START_DEPOSIT plus everything it has won or lost."""
        return START_DEPOSIT + self.st["realized"]

    def stake(self) -> float:
        if STAKE_MODE == "usd":
            usd = STAKE_USD
        else:
            usd = self.deposit() * STAKE_PCT / 100.0
        return round(min(MAX_ORDER_USD, max(MIN_ORDER_USD, usd)), 2)

    def day_reset(self):
        d = time.strftime("%Y-%m-%d", time.gmtime())
        if self.st["day"] != d:
            self.st["day"], self.st["day_usd"] = d, 0.0

    # ---- trades in
    def on_trade(self, r: dict, source: str):
        w = str(r.get("proxy_wallet") or r.get("proxyWallet") or "").lower()
        if w not in self.group_set:
            return
        self.stats[f"group_any_{source}"] += 1      # diagnostics: group trades seen by this feed before filters
        slug = r.get("event_slug") or r.get("eventSlug") or r.get("slug") or ""
        token = str(r.get("token_id") or r.get("asset") or "")
        side = str(r.get("side") or "").upper()
        size, price = f(r.get("size")), f(r.get("price"))
        ts = f(r.get("timestamp"))
        if ts > 1e11:
            ts /= 1000.0
        tx = str(r.get("transaction_hash") or r.get("transactionHash") or "")
        if not token or side not in ("BUY", "SELL") or size <= 0 or not (0 < price < 1):
            return
        if source != "chain" and (tx.lower(), w, token) in self.chain_tx:
            return                                          # already counted from the chain (amounts aggregated)
        key = f"{tx}|{token}|{side}|{size:.4f}|{w}" if tx else f"{w}|{token}|{side}|{size:.4f}|{price:.4f}|{int(ts)}"
        if key in self.seen:
            return
        self.seen.add(key)
        if source != "chain" and tx:
            self.api_tx.add((tx.lower(), w, token))
        self.stats[f"trades_{source}"] += 1
        if not self.backfilling:                    # how late this feed saw the trade
            self.lags[source].append(max(0.0, time.time() - ts))
        cond = str(r.get("condition_id") or r.get("conditionId") or "")
        t = self.tokens.get(token)
        if t is None:
            t = self.tokens[token] = Token(cond, slug, str(r.get("title") or ""), str(r.get("outcome") or ""))
        if not t.condition and cond:
            t.condition = cond
        e = t.traders.get(w)
        if e is None:
            e = t.traders[w] = Entry()
        e.last_ts = ts
        if side == "BUY":
            e.bought += size * price
            e.shares += size
            e.peak = max(e.peak, e.shares)
            self.cond_sides[(t.condition, w)].add(token)
            if e.bought >= MIN_TRADER_USD and (t.condition, w) not in self.fired:
                self.fired.add((t.condition, w))
                self.check(token, t, w, ts, price)
        else:
            e.shares = max(0.0, e.shares - size)
            if e.peak > 0 and e.shares <= e.peak * (1 - SELL_SHARE) + 1e-6:
                self.on_leader_sale(token, w, ts, price, e)

    def halted(self) -> bool:
        """Live only: in paper the statistics must go on whatever the result."""
        return MODE == "live" and MAX_DRAWDOWN_PCT > 0 and \
            self.st["peak"] - self.st["realized"] >= START_DEPOSIT * MAX_DRAWDOWN_PCT / 100.0

    def check(self, token: str, t: Token, w: str, ts: float, price: float):
        """Trader w has just reached MIN_TRADER_USD in this market for the first time."""
        now = time.time()
        age = now - ts
        sig = dict(token=token, slug=t.slug, title=t.title, outcome=t.outcome, trader=TRADERS[w], wallet=w,
                   trigger_price=round(price, 4), age_s=round(age, 1), his_usd=round(t.traders[w].bought, 2))
        if age > MAX_SIGNAL_AGE_S:
            self.stats["signal_stale"] += 1
            if not self.backfilling:               # history replayed at startup is expected to be old: count only
                jlog("signal_stale", **sig)
            return
        pos = self.st["open"].get(token)
        if pos is not None and w not in pos["traders"]:
            pos["traders"].append(w)               # a second trader on a side the bot holds: noted, no extra order
            self.save()
            jlog("confirm", entry=pos["avg"], **sig)
            return
        why = None
        if not t.condition:
            why = "market unknown"
        elif len(self.cond_sides[(t.condition, w)]) > 1:
            why = "he holds both sides"
        elif t.condition in self.st["conditions"] or t.condition in self.busy:
            why = "market already traded"
        elif not MIN_PRICE <= price <= MAX_PRICE:
            why = "price outside MIN_PRICE..MAX_PRICE"
        if why:
            self.stats["skip_" + why.split()[0]] += 1
            jlog("skip", reason=why, **sig)
            return
        self.busy.add(t.condition)
        self.loop_task(self.start_entry(token, t, price, sig))

    async def market_info(self, condition: str) -> dict | None:
        """Start of the game and fee rate. None = the market could not be read."""
        body, m = await asyncio.gather(
            self.api.get(f"{GAMMA}/markets", {"condition_ids": condition}, tries=3, fast=True),
            self.api.get(f"{CLOB}/markets/{condition}", tries=3, fast=True), return_exceptions=True)
        g = next((x for x in rows(body) if str(x.get("conditionId")).lower() == condition.lower()), None) \
            if not isinstance(body, BaseException) else None
        m = m if isinstance(m, dict) else None
        if g is None and m is None:
            return None
        start = parse_time((g or {}).get("gameStartTime")) or parse_time((m or {}).get("game_start_time"))
        fee = FEE_RATE
        if g is not None:
            sch = g.get("feeSchedule") or {}
            fee = f(sch.get("rate"), FEE_RATE) if g.get("feesEnabled") else 0.0
        return {"start": start, "fee": fee, "closed": bool((m or {}).get("closed") or (g or {}).get("closed")),
                "end": (g or {}).get("endDate") or (m or {}).get("end_date_iso")}

    async def start_entry(self, token: str, t: Token, price: float, sig: dict):
        go = False
        try:
            info = await self.market_info(t.condition)
            now = time.time()
            why = None
            if info is None:
                why = "market data unavailable"
            elif info["closed"]:
                why = "market closed"
            elif SKIP_STARTED and info["start"] and now >= info["start"]:
                why = "game already started"
            if why:
                self.stats["skip_" + why.split()[0]] += 1
                jlog("skip", reason=why, **sig)
                return
            sig["fee_rate"] = info["fee"]
            sig["start"] = int(info["start"]) if info["start"] else None
            sig["end"] = info["end"]
            self.st["signals"] += 1
            jlog("signal", **sig)
            go = True
        except Exception as e:  # noqa: BLE001
            jlog("signal_error", err=f"{type(e).__name__}: {e}"[:300], **sig)
        finally:
            if not go:
                self.busy.discard(t.condition)
        await self.execute(token, t, price, sig)

    # ---- execution
    def on_leader_sale(self, token: str, w: str, ts: float, price: float, e: Entry):
        """Trader w has sold SELL_SHARE of his position: sell too (COPY_SELLS) or only note the price for the statistics."""
        pos = self.st["open"].get(token)
        if pos is None or w != pos["wallet"] or pos.get("sale") or ts < pos["opened"] - 60:
            return
        age = time.time() - ts
        pos["sale"] = {"price": round(price, 4), "ts": int(ts), "held_s": int(ts - pos["opened"])}
        self.save()
        jlog("leader_sold", token=token, trader=pos["trader"], slug=pos["slug"], outcome=pos["outcome"], age_s=round(age, 1),
             entry=pos["avg"], left=round(e.shares / e.peak, 2), act=COPY_SELLS and age <= EXIT_MAX_AGE_S, **pos["sale"])
        if age <= EXIT_MAX_AGE_S:
            self.exiting.add(token)
            self.loop_task(self.exit_position(token, price))

    async def exit_position(self, token: str, implied: float):
        """Sell the whole position. With COPY_SELLS=false only the achievable price is noted for the statistics."""
        try:
            pos = self.st["open"][token]
            floor = max(implied - EXIT_SLIPPAGE, 0.01)
            deadline = time.time() + EXIT_RETRY_S
            sold = usd = 0.0
            attempts = 0
            if MODE == "paper" or not COPY_SELLS:
                await asyncio.sleep(PAPER_DELAY_S)
            while time.time() < deadline and pos["shares"] - (0 if COPY_SELLS else sold) > 0.01:
                attempts += 1
                b = await self.api.get(f"{CLOB}/book", {"token_id": token}, tries=2, fast=True)
                bids = sorted(((f(x["price"]), f(x["size"])) for x in (b or {}).get("bids", []) if f(x.get("size")) > 0),
                              key=lambda x: -x[0])
                got_sh = got_usd = 0.0
                if bids and bids[0][0] >= floor - 1e-9:
                    if MODE == "live" and COPY_SELLS:
                        got_sh, got_usd, state = await self.live_sell(token, pos, floor, str(b.get("tick_size") or "0.01"))
                        if state != "ok":
                            if state == "unknown":
                                return              # pending_loop finds out what happened to it
                            break
                    else:
                        for p, s in bids:
                            left = pos["shares"] - got_sh - (0 if COPY_SELLS else sold)
                            if p < floor - 1e-9 or left <= 0:
                                break
                            take = min(s, left)
                            got_sh += take
                            got_usd += take * p
                    if got_sh > 0:
                        sold += got_sh
                        usd += got_usd
                        if COPY_SELLS:
                            self.apply_sale(token, got_sh, got_usd)
                        if token not in self.st["open"] or (not COPY_SELLS and pos["shares"] - sold <= 0.01):
                            break
                        await asyncio.sleep(0.3 if MODE == "live" else 2.0)     # let the book refill
                        continue
                await asyncio.sleep(1.0)
            if not COPY_SELLS:
                if sold > 0:
                    self.note_shadow_exit(pos, sold, usd)
                return
            if token in self.st["open"]:
                jlog("exit_incomplete", token=token, slug=pos["slug"], sold=round(sold, 4), left=pos["shares"], floor=round(floor, 4),
                     attempts=attempts, note="no buyers above the floor: the rest is held to resolution")
        except Exception as e:  # noqa: BLE001
            jlog("exit_error", token=token, err=f"{type(e).__name__}: {e}"[:300])
        finally:
            self.exiting.discard(token)

    def note_shadow_exit(self, pos: dict, shares: float, usd: float):
        px = usd / shares
        pos["shadow_exit"] = {"shares": round(shares, 4), "usd": round(usd - pos["fee_rate"] * px * (1 - px) * shares, 4)}
        self.save()
        jlog("exit_shadow", token=pos["token"], slug=pos["slug"], price=round(px, 4), entry=pos["avg"], shares=round(shares, 4))

    def apply_sale(self, token: str, shares: float, usd: float):
        """Book a (partial) sale; the position is closed when nothing is left."""
        pos = self.st["open"][token]
        px = usd / shares
        pos.setdefault("bought", pos["shares"])                 # original size, for the hold-to-the-end comparison
        pos["shares"] = round(pos["shares"] - shares, 4)
        pos["sold_usd"] = round(pos.get("sold_usd", 0.0) + usd - pos["fee_rate"] * px * (1 - px) * shares, 4)
        jlog("sold", token=token, slug=pos["slug"], outcome=pos["outcome"], price=round(px, 4), entry=pos["avg"],
             shares=round(shares, 4), left=pos["shares"], mode=MODE)
        if pos["shares"] <= max(0.01, pos["bought"] * 0.01):
            pnl = round(pos["sold_usd"] - pos["cost"], 4)
            self.book_pnl(pnl)
            pos["pnl_exit"] = pnl
            self.st["exited"][token] = pos                      # waits for the result of the market (statistics only)
            del self.st["open"][token]
            jlog("exited", token=token, slug=pos["slug"], pnl=pnl, realized=self.st["realized"], held_s=int(time.time() - pos["opened"]))
        self.save()

    def book_pnl(self, pnl: float):
        self.st["realized"] = round(self.st["realized"] + pnl, 4)
        self.st["peak"] = max(self.st["peak"], self.st["realized"])

    async def live_sell(self, token: str, pos: dict, floor: float, tick: str):
        """One FAK sale of the whole position: (shares, USD, ok | none | stop | unknown). Noted in the state before it is sent."""
        shares = pos["shares"]
        try:                                        # never offer more than the wallet really holds
            b = await self.client.get_balance_allowance(asset_type="CONDITIONAL", token_id=str(token))
            held = f(getattr(b, "balance", None), -1.0) / 1e6
            if held > 0:                            # 0 right after a buy is the exchange's stale cache, not the truth
                shares = min(shares, held)
        except Exception as e:  # noqa: BLE001
            jlog("sell_balance_error", token=token, err=str(e)[:160])
        shares = float(Decimal(str(max(shares, 0.0))).quantize(Decimal("0.01"), rounding=ROUND_DOWN))
        if shares <= 0:
            jlog("sell_nothing", token=token, booked=pos["shares"])
            return 0.0, 0.0, "stop"
        t = Decimal(str(tick or "0.01"))
        low_px = max(float((Decimal(str(floor)) / t).to_integral_value(rounding=ROUND_UP) * t), float(t))
        pos["sell_pending"] = {"token": token, "sent": time.time(), "order_id": None, "shares": shares}
        self.save()

        def done(sh, usd, state):
            pos.pop("sell_pending", None)
            self.save()
            return sh, usd, state

        t0 = time.time()
        try:
            resp = await asyncio.wait_for(self.client.place_market_order(
                asset_id=str(token), side="SELL", shares=str(shares), min_price=str(low_px), order_type="FAK", builder_code=BUILDER_CODE), timeout=25)
        except Exception as e:  # noqa: BLE001
            definite, refused, nomatch, msg = classify_order_error(e)
            jlog("sell_error", token=token, shares=shares, floor=low_px, err=msg, nomatch=nomatch, refused=refused, unknown=not definite)
            return done(0.0, 0.0, "stop" if refused and "balance" not in msg.lower() else "ok") if definite else (0.0, 0.0, "unknown")
        ms = int((time.time() - t0) * 1000)
        if not getattr(resp, "ok", False):
            code = str(getattr(resp, "code", ""))
            jlog("sell_rejected", token=token, shares=shares, floor=low_px, code=code, ms=ms, err=str(getattr(resp, "message", ""))[:200])
            return done(0.0, 0.0, "ok")        # tried again until EXIT_RETRY_S is over
        sh, usd = f(getattr(resp, "making_amount", 0)), f(getattr(resp, "taking_amount", 0))
        oid = str(getattr(resp, "order_id", "") or "") or None
        jlog("sell_order", token=token, shares=shares, floor=low_px, status=str(getattr(resp, "status", "")), sold=sh, usd=usd, ms=ms, order_id=oid)
        if sh > 0 and usd > 0:
            return done(sh, usd, "ok")
        pos["sell_pending"]["order_id"] = oid       # accepted, result not known yet (matching delay)
        self.save()
        return 0.0, 0.0, "unknown"

    async def book(self, token: str):
        b = await self.api.get(f"{CLOB}/book", {"token_id": token}, tries=2, fast=True)
        asks = sorted(((f(a["price"]), f(a["size"])) for a in (b or {}).get("asks", []) if f(a.get("size")) > 0),
                      key=lambda x: x[0])
        return asks, str((b or {}).get("tick_size") or "0.01")

    async def execute(self, token: str, t: Token, trig: float, sig: dict):
        try:
            self.day_reset()
            if self.halted():
                jlog("skip", reason="drawdown limit", token=token, slug=t.slug, realized=self.st["realized"], peak=self.st["peak"])
                return
            if len(self.st["open"]) + len(self.busy) + len(self.st["pending"]) > MAX_OPEN_POSITIONS:
                jlog("skip", reason="max open positions", token=token)
                return
            usd = self.stake()
            reserved = (len(self.busy) - 1 + len(self.st["pending"])) * usd      # other orders in flight
            if MAX_DAILY_PCT > 0 and self.st["day_usd"] + reserved + usd > max(self.deposit(), START_DEPOSIT) * MAX_DAILY_PCT / 100.0:
                jlog("skip", reason="daily limit", token=token, day_usd=self.st["day_usd"])
                return
            if sum(p["cost"] for p in self.st["open"].values()) + reserved + usd > self.deposit():
                self.stats["cash_short"] += 1       # paper goes on (statistics)
                if MODE == "live":
                    jlog("skip", reason="deposit of the bot is used up", token=token, slug=t.slug, deposit=round(self.deposit(), 2))
                    return
            if MODE == "paper":
                await asyncio.sleep(PAPER_DELAY_S)
            limit = min(trig + MAX_SLIPPAGE, MAX_PRICE)
            deadline = time.time() + EXEC_RETRY_S
            filled_usd = filled_sh = 0.0
            attempts = 0
            unknown = refused = False
            best = None
            while time.time() < deadline and filled_usd < usd - 0.5:
                if SKIP_STARTED and sig.get("start") and time.time() >= sig["start"]:
                    break                           # the game has started while the order was waiting
                attempts += 1
                pause = 2.0
                asks, tick = await self.book(token)
                cap = px_down(limit, tick)
                best = asks[0][0] if asks else None
                if MAX_PRICE_DROP > 0 and best is not None and filled_usd <= 0 and best < trig - MAX_PRICE_DROP:
                    self.stats["skip_price_dropped"] += 1
                    jlog("skip", reason="price dropped", token=token, slug=t.slug, trigger=round(trig, 4), ask=best)
                    return
                if best is not None and best <= cap + 1e-9:
                    want = usd - filled_usd
                    if MODE == "live":
                        got_usd, got_sh, unknown, refused = await self.live_buy(token, want, cap, t, trig, sig)
                        pause = 0.3
                    else:
                        got_usd, got_sh = self.paper_fill(asks, want, cap)
                    filled_usd += got_usd
                    filled_sh += got_sh
                    if refused:
                        break  # no money / account not allowed: repeating the order cannot help
                    if unknown:
                        break  # order accepted without a fill report: never send a second one blindly
                    if got_usd > 0 and MODE == "paper":
                        break  # one fill per book snapshot: paper never re-uses the same liquidity
                    if got_usd > 0:
                        continue
                await asyncio.sleep(pause)
            if unknown and filled_sh <= 0:
                return                              # stays in "pending": pending_loop finds out what happened to it
            if filled_sh <= 0:
                self.st["missed"] += 1
                jlog("missed", token=token, trader=sig["trader"], his_price=round(trig, 4), limit=round(limit, 4), ask=best, attempts=attempts, slug=t.slug)
                return
            self.open_position(token, t.condition, t.slug, t.title, t.outcome, filled_usd, filled_sh, trig, sig)
        except Exception as e:  # noqa: BLE001
            jlog("exec_error", token=token, err=f"{type(e).__name__}: {e}"[:300])
        finally:
            self.busy.discard(t.condition)

    def open_position(self, token, condition, slug, title, outcome, usd, shares, trig, sig):
        pos = self.st["open"].get(token)
        if pos:                                     # the rest of a partly filled order found later
            pos["shares"] = round(pos["shares"] + shares, 4)
            pos["spent"] = round(pos["spent"] + usd, 4)
        else:
            pos = {"token": token, "condition": condition, "slug": slug, "title": title, "outcome": outcome,
                   "shares": round(shares, 4), "spent": round(usd, 4), "trigger_price": trig, "trader": sig["trader"],
                   "wallet": sig["wallet"], "traders": [sig["wallet"]], "fee_rate": sig["fee_rate"], "start": sig.get("start"),
                   "end": sig.get("end"), "opened": int(time.time())}
            self.st["open"][token] = pos
        px = pos["spent"] / pos["shares"]
        pos["avg"] = round(px, 4)
        pos["fee"] = round(pos["fee_rate"] * px * (1 - px) * pos["shares"], 4)
        pos["builder_fee"] = round(BUILDER_FEE * pos["spent"], 4)
        pos["cost"] = round(pos["spent"] + pos["fee"] + pos["builder_fee"], 4)
        if condition not in self.st["conditions"]:
            self.st["conditions"].append(condition)
        self.day_reset()
        self.st["day_usd"] += usd
        self.save()
        jlog("entered", slip=round(pos["avg"] - trig, 4), **{k: v for k, v in pos.items() if k != "traders"}, mode=MODE)
        t = self.tokens.get(token)
        e = t.traders.get(pos["wallet"]) if t is not None else None
        if e is not None and e.peak > 0 and e.shares <= e.peak * (1 - SELL_SHARE) + 1e-6:
            self.on_leader_sale(token, pos["wallet"], max(e.last_ts, pos["opened"]), trig, e)     # he sold while the order was on its way

    @staticmethod
    def paper_fill(asks, usd: float, limit: float):
        spent = shares = 0.0
        for p, s in asks:
            if p > limit or spent >= usd:
                break
            take = min(s, (usd - spent) / p)
            spent += take * p
            shares += take
        return spent, shares

    async def init_live(self):
        """Official SDK (as in flow2bot): PK (+ optional FUNDER); wallet type and POLY_1271 signing are chosen by the SDK."""
        from polymarket import AsyncSecureClient
        if not PK:
            raise SystemExit("MODE=live needs PK in the env")
        kw = {"private_key": PK}
        if FUNDER:
            kw["wallet"] = FUNDER
        self.client = await AsyncSecureClient.create(**kw)
        bal = None
        try:
            b = await self.client.get_balance_allowance(asset_type="COLLATERAL")
            bal = getattr(b, "balance", None)
        except Exception as e:  # noqa: BLE001
            jlog("live_balance_error", err=str(e)[:200])
        jlog("live_ready", wallet=getattr(self.client, "wallet", None), wallet_type=str(getattr(self.client, "wallet_type", "")),
             balance=str(bal) if bal is not None else None)

    async def live_buy(self, token: str, usd: float, cap: float, t: Token, trig: float, sig: dict):
        """One FAK buy: (spent USD, shares, unknown, refused).
        The order is written to the state file BEFORE it is sent, so neither a crash nor a lost answer can hide it."""
        amount = usd_down(usd)
        if amount < 1.0:
            return 0.0, 0.0, False, True
        p = {"token": token, "condition": t.condition, "slug": t.slug, "title": t.title, "outcome": t.outcome,
             "trigger_price": trig, "sig": {k: sig.get(k) for k in ("trader", "wallet", "fee_rate", "start", "end")},
             "usd": amount, "cap": cap, "sent": time.time(), "order_id": None}
        self.st["pending"][token] = p
        if t.condition not in self.st["conditions"]:
            self.st["conditions"].append(t.condition)
        self.save()

        def done(spent, shares, refused):
            self.st["pending"].pop(token, None)
            if spent <= 0 and token not in self.st["open"] and t.condition in self.st["conditions"]:
                self.st["conditions"].remove(t.condition)       # nothing bought: another trader may still trigger it
            self.save()
            return spent, shares, False, refused

        t0 = time.time()
        try:
            resp = await asyncio.wait_for(self.client.place_market_order(
                asset_id=str(token), side="BUY", amount=str(amount), max_price=str(cap), order_type="FAK", builder_code=BUILDER_CODE), timeout=25)
        except Exception as e:  # noqa: BLE001
            definite, refused, nomatch, msg = classify_order_error(e)
            jlog("order_error", token=token, usd=amount, cap=cap, err=msg, nomatch=nomatch, refused=refused,
                 unknown=not definite)
            return done(0.0, 0.0, refused) if definite else (0.0, 0.0, True, False)
        ms = int((time.time() - t0) * 1000)
        if not getattr(resp, "ok", False):
            code = str(getattr(resp, "code", ""))
            jlog("order_rejected", token=token, usd=amount, cap=cap, code=code, ms=ms, err=str(getattr(resp, "message", ""))[:200])
            return done(0.0, 0.0, code == "not_enough_balance")
        spent, shares = f(getattr(resp, "making_amount", 0)), f(getattr(resp, "taking_amount", 0))
        status = str(getattr(resp, "status", ""))
        oid = str(getattr(resp, "order_id", "") or "") or None
        jlog("order", token=token, usd=amount, cap=cap, status=status, spent=spent, shares=shares, ms=ms, order_id=oid)
        if spent > 0 and shares > 0:
            return done(spent, shares, False)
        p["order_id"] = oid                         # accepted without a fill yet: matching delay on a live game
        self.save()
        return 0.0, 0.0, True, False

    async def find_fill(self, p: dict, side: str = "BUY"):
        """(usd, shares, final) of an order with an unclear result, from the account's own trades and the order record."""
        usd = shares = 0.0
        async for tr in self.client.list_account_trades(asset_id=p["token"], after=str(int(p["sent"]) - 5)).iter_items():
            if str(getattr(tr, "trader_side", "")) != "TAKER" or str(tr.side) != side:
                continue
            if p["order_id"] and str(tr.taker_order_id).lower() != p["order_id"].lower():
                continue
            if "FAILED" in str(tr.status).upper():
                continue
            usd += f(tr.price) * f(tr.size)
            shares += f(tr.size)
        if not p["order_id"]:
            return usd, shares, False
        try:
            o = await self.client.get_order(order_id=p["order_id"])
        except Exception:  # noqa: BLE001
            return usd, shares, False
        matched, status = f(o.size_matched), str(o.status).upper()
        return usd, shares, not any(x in status for x in ("LIVE", "DELAYED")) and shares >= matched - 0.02

    async def pending_loop(self):
        """Orders without a clear answer: ask the exchange until it is known. The market stays blocked meanwhile."""
        while not self.stop.is_set():
            for token, pos in list(self.st["open"].items()):
                p = pos.get("sell_pending")
                if not p or token in self.exiting:
                    continue
                age = time.time() - p["sent"]
                try:
                    usd, shares, final = await self.find_fill(p, "SELL")
                except Exception:  # noqa: BLE001
                    continue
                if not final and age < 90:
                    continue
                pos.pop("sell_pending", None)
                self.save()
                jlog("sell_pending_result", token=token, slug=pos["slug"], shares=round(shares, 4), usd=round(usd, 4), age_s=int(age))
                if shares > 0:
                    self.apply_sale(token, min(shares, pos["shares"]), usd)
            for token, p in list(self.st["pending"].items()):
                if p["condition"] in self.busy:
                    continue                        # the order is being sent right now
                age = time.time() - p["sent"]
                try:
                    usd, shares, final = await self.find_fill(p)
                except Exception as e:  # noqa: BLE001
                    if not p.get("warned"):
                        p["warned"] = True
                        jlog("pending_error", token=token, err=f"{type(e).__name__}: {e}"[:200])
                    continue
                if not final and age < 90:
                    continue                        # give the exchange time to report every fill
                self.st["pending"].pop(token, None)
                if shares > 0:
                    jlog("pending_filled", token=token, slug=p["slug"], usd=round(usd, 4), shares=round(shares, 4), age_s=int(age))
                    self.open_position(token, p["condition"], p["slug"], p["title"], p["outcome"], usd, shares,
                                       p["trigger_price"], p["sig"])
                else:
                    self.st["missed"] += 1
                    self.save()
                    jlog("pending_no_fill", token=token, slug=p["slug"], order_id=p["order_id"], age_s=int(age))
            await self.sleep(3)

    # ---- resolution
    def settle(self, token: str, pos: dict, pay: float):
        """The market is decided, a share pays `pay` (1, 0, or 0.5 for a cancelled market).
        pnl = what the bot really made; pnl_hold / pnl_exit = both ways, for the comparison."""
        size = pos.get("bought", pos["shares"])
        pnl_hold = round(size * pay - pos["cost"], 4)
        if token in self.st["exited"]:
            pnl = pnl_exit = pos["pnl_exit"]                    # already booked when it was sold
            del self.st["exited"][token]
        else:
            pnl = round(pos["shares"] * pay + pos.get("sold_usd", 0.0) - pos["cost"], 4)
            sh = pos.get("shadow_exit")
            pnl_exit = round(sh["usd"] + (size - sh["shares"]) * pay - pos["cost"], 4) if sh else pnl
            self.book_pnl(pnl)
            del self.st["open"][token]
        self.st["sum_hold"] = round(self.st["sum_hold"] + pnl_hold, 4)
        self.st["sum_exit"] = round(self.st["sum_exit"] + pnl_exit, 4)
        self.st["sum_cost"] = round(self.st["sum_cost"] + pos["cost"], 4)
        row = {**{k: pos.get(k) for k in ("token", "slug", "title", "outcome", "trader", "trigger_price", "avg", "cost", "fee_rate", "sale")},
               "won": pay > 0.5, "pay": pay, "pnl": pnl, "pnl_hold": pnl_hold, "pnl_exit": pnl_exit, "exited": "pnl_exit" in pos,
               "also": len(pos["traders"]) - 1, "opened": pos["opened"], "closed": int(time.time())}
        self.st["closed"].append(row)
        self.save()
        jlog("resolved", trader=pos["trader"], slug=pos["slug"], outcome=pos["outcome"], won=row["won"], exited=row["exited"], pnl=pnl,
             pnl_hold=pnl_hold, pnl_exit=pnl_exit, realized=self.st["realized"], halted=self.halted(), detail=row,
             redeem="redeem in the Polymarket app" if MODE == "live" and pay > 0 and not row["exited"] else "")

    async def resolve_loop(self):
        while not self.stop.is_set():
            for token, pos in [*self.st["open"].items(), *self.st["exited"].items()]:
                if pos.get("sell_pending") or token in self.exiting:
                    continue
                m = await self.api.get(f"{CLOB}/markets/{pos['condition']}")
                if not m:
                    continue
                toks = m.get("tokens") or []
                me = next((x for x in toks if str(x.get("token_id")) == token), None)
                if me is None:
                    continue
                if not m.get("closed"):
                    pos["mark"] = f(me.get("price"), pos["avg"])       # last price, for the value of the open bets
                    continue
                if any(x.get("winner") for x in toks):
                    self.settle(token, pos, 1.0 if me.get("winner") else 0.0)
                elif len(toks) == 2 and all(abs(f(x.get("price")) - 0.5) < 1e-9 for x in toks):
                    self.settle(token, pos, 0.5)                       # cancelled market
                else:
                    self.stats["no_winner_yet"] += 1
            await self.sleep(RESOLVE_EVERY_S)

    # ---- feeds
    async def rtds_loop(self):
        if not RTDS_ENABLED or websockets is None:
            return
        sub = {"action": "subscribe", "subscriptions": [{"topic": "activity", "type": "trades"}]}
        backoff = 1.0
        while not self.stop.is_set():
            try:
                async with websockets.connect(RTDS, open_timeout=10, close_timeout=2, max_size=2 ** 22) as ws:
                    await ws.send(json.dumps(sub))
                    self.stats["rtds_connects"] += 1
                    backoff = 1.0
                    last_ping = last_data = time.monotonic()
                    while not self.stop.is_set():
                        if time.monotonic() - last_ping > 5:
                            await ws.send("PING")
                            last_ping = time.monotonic()
                        if time.monotonic() - last_data > 60:
                            raise TimeoutError("rtds stall")
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            continue
                        if not isinstance(raw, str) or raw.strip().upper() in ("PONG", "PING", ""):
                            continue
                        try:
                            msg = json.loads(raw)
                        except ValueError:
                            continue
                        if msg.get("topic") != "activity":
                            continue
                        last_data = time.monotonic()
                        pl = msg.get("payload")
                        for p in (pl if isinstance(pl, list) else [pl]):
                            if isinstance(p, dict):
                                self.stats["rtds_msgs"] += 1
                                if p.get("timestamp") is None and msg.get("timestamp") is not None:
                                    p = dict(p, timestamp=msg["timestamp"])
                                self.on_trade(p, "rtds")
            except Exception as e:  # noqa: BLE001
                self.stats["rtds_errors"] += 1
                log.warning(f"rtds {type(e).__name__}: {e}"[:200])
            await self.sleep(backoff + random.random())
            backoff = min(backoff * 2, 30)

    # ---- on-chain detection: fills of the traders' own orders, seconds after the block
    def decode_log(self, lg: dict):
        """(wallet, token, side, shares, usd, tx, key) of an OrderFilled / OrdersMatched log of a trader's order, or None."""
        topics = lg.get("topics") if isinstance(lg.get("topics"), list) else []
        if len(topics) < 3 or lg.get("removed"):
            return None
        t0 = str(topics[0]).lower()
        if t0 not in (T_FILLED, T_MATCHED):
            return None
        w = "0x" + str(topics[2])[-40:].lower()
        if w not in self.group_set:
            return None
        data = str(lg.get("data") or "").removeprefix("0x")
        if len(data) < 64 * 4:
            return None
        side_n, token, ma, ta = (int(data[64 * i:64 * i + 64], 16) for i in range(4))
        side = {0: "BUY", 1: "SELL"}.get(side_n)
        if side is None or ma <= 0 or ta <= 0:
            return None
        usd, shares = (ma, ta) if side == "BUY" else (ta, ma)
        if usd > shares:
            return None
        tx = str(lg.get("transactionHash") or "").lower()
        taker = "0x" + str(topics[3])[-40:].lower() if len(topics) > 3 else ""
        exchange = str(lg.get("address") or "").lower()
        is_taker = t0 == T_MATCHED or taker == exchange or taker in EXCHANGE_SET
        # the taker order shows up twice per tx (taker OrderFilled + OrdersMatched): one key for both
        key = f"ch|{tx}|T|{w}|{token}|{side}" if is_taker else f"ch|{tx}|M|{lg.get('logIndex')}"
        return w, str(token), side, shares / 1e6, usd / 1e6, tx, key

    async def token_meta(self, token: str) -> dict | None:
        m = self.meta.get(token)
        if m is not None:
            return m
        t = self.tokens.get(token)
        if t is not None and t.slug:
            m = {"event_slug": t.slug, "condition_id": t.condition, "title": t.title, "outcome": t.outcome}
        else:
            body = await self.api.get(f"{DATA_API}/v2/tokens", {"token_id": token}, fast=True)
            r = next((x for x in rows(body) if str(x.get("token_id")) == token), None)
            if r is None:
                return None
            m = {"event_slug": r.get("event_slug") or r.get("market_slug") or r.get("slug") or "",
                 "condition_id": r.get("condition_id") or "", "title": r.get("title") or "", "outcome": r.get("outcome") or ""}
        self.meta[token] = m
        return m

    async def on_chain_fill(self, dec):
        w, token, side, shares, usd, tx, key = dec
        if key in self.seen:
            return
        self.seen.add(key)
        try:
            m = await self.token_meta(token)
        except Exception as e:  # noqa: BLE001
            jlog("chain_meta_error", token=token, err=str(e)[:160])
            return
        if m is None:
            return
        if (tx, w, token) in self.api_tx:
            return                                              # RTDS or polling was faster and has counted it
        self.chain_tx.add((tx, w, token))
        self.on_trade({"proxy_wallet": w, "token_id": token, "side": side, "size": shares, "price": usd / shares,
                       "timestamp": time.time(), "transaction_hash": f"{key}", **m}, "chain")

    async def chain_loop(self):
        if not POLYGON_WS_URL or websockets is None:
            jlog("chain_disabled", reason="POLYGON_WS_URL not set" if not POLYGON_WS_URL else "websockets missing")
            return
        backoff = 1.0
        while not self.stop.is_set():
            host = POLYGON_WS_URL.split("//", 1)[-1].split("/", 1)[0]
            jlog("chain_connecting", host=host)       # the key in the URL path is never logged
            try:
                async with websockets.connect(POLYGON_WS_URL, open_timeout=10, close_timeout=2, max_size=2 ** 24) as ws:
                    group = self.group_set
                    flt = {"address": EXCHANGES, "topics": [[T_FILLED], None,   # OrdersMatched only repeats the taker fill: half the Alchemy cost without it
                                                             ["0x" + "0" * 24 + a[2:] for a in sorted(group)]]}
                    await ws.send(json.dumps({"jsonrpc": "2.0", "id": 1, "method": "eth_subscribe", "params": ["logs", flt]}))
                    self.stats["chain_connects"] += 1
                    backoff = 1.0
                    last_hb = last_msg = time.monotonic()
                    hb_id = 100
                    while not self.stop.is_set():
                        if time.monotonic() - last_hb > CHAIN_HEARTBEAT_S:
                            hb_id += 1
                            await ws.send(json.dumps({"jsonrpc": "2.0", "id": hb_id, "method": "eth_blockNumber", "params": []}))
                            last_hb = time.monotonic()
                        if time.monotonic() - last_msg > CHAIN_HEARTBEAT_S * 3:
                            raise TimeoutError("chain socket silent")
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            continue
                        last_msg = time.monotonic()
                        try:
                            msg = json.loads(raw)
                        except ValueError:
                            continue
                        if msg.get("id") == 1:
                            if msg.get("error"):
                                raise RuntimeError(f"eth_subscribe: {msg['error']}")
                            jlog("chain_subscribed", wallets=len(group), sub=msg.get("result"))
                            continue
                        if msg.get("method") != "eth_subscription":
                            continue
                        lg = (msg.get("params") or {}).get("result")
                        if not isinstance(lg, dict):
                            continue
                        self.stats["chain_logs"] += 1
                        dec = self.decode_log(lg)
                        if dec is not None:
                            self.loop_task(self.on_chain_fill(dec))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                self.stats["chain_errors"] += 1
                jlog("chain_error", err=f"{type(e).__name__}: {str(e).replace(POLYGON_WS_URL, '<ws-url>')}"[:200])
            await self.sleep(backoff + random.random())
            backoff = min(backoff * 2, 60)

    async def poll_wallet(self, w: str, start: int | None = None):
        """Recent trades of one wallet; with start= reads the whole window page by page (startup backfill)."""
        params = {"user": w, "limit": "500" if start else "50", "taker_only": "false"}
        # the API answers a repeated URL from a cache up to 5 minutes old: a moving start makes every poll a fresh request
        params["start"] = str(start or int(time.time() - 3600))
        got = []
        for _ in range(20 if start else 1):
            body = await self.api.get(f"{DATA_API}/v2/trades", params)
            data = rows(body)
            got.extend(data)
            pag = body.get("pagination") if isinstance(body, dict) else None
            if not start or not data or not pag or not pag.get("has_more") or not pag.get("next_cursor"):
                break
            params = {**params, "cursor": pag["next_cursor"]}
        for r in sorted(got, key=lambda x: f(x.get("timestamp"))):
            self.on_trade(r, "poll")

    async def poll_loop(self):
        while not self.stop.is_set():
            members = list(self.group_set)
            gap = POLL_S / max(1, len(members))
            for w in members:
                if self.stop.is_set():
                    return
                self.loop_task(self.poll_wallet(w))
                await asyncio.sleep(gap)

    def loop_task(self, coro):
        t = asyncio.get_running_loop().create_task(coro)
        t.add_done_callback(lambda x: x.exception() if not x.cancelled() else None)

    async def backfill(self, wallets):
        """Earlier trades of the traders: positions they already have are known and not copied."""
        start = int(time.time() - HISTORY_DAYS * 86400)
        self.backfilling = True
        try:
            await asyncio.gather(*(self.poll_wallet(w, start) for w in wallets))
        finally:
            self.backfilling = False

    def split_stats(self) -> dict:
        """Closed bets per trader: [n, win rate, ROI held to the end, ROI with his sales]."""
        out = {}
        for lab in ["all", *dict.fromkeys(TRADERS.values())]:
            x = [c for c in self.st["closed"] if lab in ("all", c["trader"])]
            if x:
                cost = max(1e-9, sum(c["cost"] for c in x))
                out[lab] = [len(x), round(sum(c["won"] for c in x) / len(x), 2), round(sum(c["pnl_hold"] for c in x) / cost, 3),
                            round(sum(c["pnl_exit"] for c in x) / cost, 3)]
        return out

    async def balance(self):
        if self.client is None:
            return None
        try:
            b = await self.client.get_balance_allowance(asset_type="COLLATERAL")
            return str(getattr(b, "balance", None))
        except Exception:  # noqa: BLE001
            return None

    async def status_loop(self):
        while not self.stop.is_set():
            await self.sleep(STATUS_EVERY_S)
            closed = self.st["closed"]
            wins = sum(c["won"] for c in closed)
            jlog("status", mode=MODE, traders=len(self.group_set), tokens=len(self.tokens), signals=self.st["signals"],
                 missed=self.st["missed"], open=len(self.st["open"]), in_bets=round(sum(p["cost"] for p in self.st["open"].values()), 2),
                 unrealized=round(sum(p["shares"] * p.get("mark", p["avg"]) + p.get("sold_usd", 0.0) - p["cost"] for p in self.st["open"].values()), 2),
                 closed=len(closed),
                 win_rate=round(wins / len(closed), 3) if closed else None, realized=self.st["realized"],
                 next_stake=self.stake(), deposit=round(self.deposit(), 2), halted=self.halted(), pending=len(self.st["pending"]),
                 waiting_result=len(self.st["exited"]), balance=await self.balance(),
                 lag_s=json.dumps({k: round(sorted(v)[len(v) // 2], 1) for k, v in self.lags.items() if v}),
                 split=json.dumps(self.split_stats(), separators=(",", ":")), **dict(self.stats))
            cutoff = time.time() - max(HISTORY_DAYS, 1) * 86400
            held = {p["condition"] for p in self.st["open"].values()}
            for tok in [k for k, t in self.tokens.items() if t.condition not in held and all(e.last_ts < cutoff for e in t.traders.values())]:
                del self.tokens[tok]               # "fired" keeps the memory that this market had its signal
            if len(self.seen) > 300_000:
                self.seen = set(list(self.seen)[-100_000:])
            if len(self.chain_tx) > 200_000:
                self.chain_tx = set(list(self.chain_tx)[-50_000:])
            if len(self.api_tx) > 200_000:
                self.api_tx = set(list(self.api_tx)[-50_000:])
            if len(self.meta) > 50_000:
                self.meta.clear()

    async def sleep(self, s: float):
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=s)
        except asyncio.TimeoutError:
            pass

    async def run(self):
        await self.api.open()
        self.load()
        jlog("start", version=VERSION, env=ENV_PATH, mode=MODE, traders=",".join(TRADERS.values()), copy_sells=COPY_SELLS,
             skip_started=SKIP_STARTED, slippage=MAX_SLIPPAGE, max_price=MAX_PRICE, max_drawdown=f"{MAX_DRAWDOWN_PCT}%",
             stake=f"{STAKE_PCT}% of ${self.deposit():.2f} = ${self.stake()}" if STAKE_MODE == "pct" else f"${self.stake()}",
             open=len(self.st["open"]), pending=len(self.st["pending"]), realized=self.st["realized"])
        if MODE == "live":
            await self.init_live()
        await self.backfill(self.group_set)
        jlog("backfill_done", tokens=len(self.tokens), trades=self.stats["trades_poll"],
             old_entries_known=self.stats["signal_stale"],
             feeds="chain+rtds+poll" if POLYGON_WS_URL else "rtds+poll (no POLYGON_WS_URL)")
        await asyncio.gather(self.chain_loop(), self.rtds_loop(), self.poll_loop(), self.resolve_loop(), self.pending_loop(), self.status_loop())


if __name__ == "__main__":
    if MODE not in ("paper", "live"):
        raise SystemExit("MODE must be paper or live")
    if not TRADERS:
        raise SystemExit("TRADERS is empty: name:0xaddress, name:0xaddress")
    _lock = open(STATE_FILE + ".lock", "w")
    try:
        fcntl.flock(_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        raise SystemExit(f"{NAME} ({MODE}) is already running: a second copy would buy everything twice")
    async def _main():
        bot = Bot()
        me = asyncio.current_task()
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, me.cancel)
        try:
            await bot.run()
        finally:
            try:
                bot.save()
            except Exception:  # noqa: BLE001
                pass
            if getattr(bot.api, "s", None) is not None:
                await bot.api.s.close()
            client = getattr(bot, "client", None)
            if client is not None and hasattr(client, "close"):
                try:
                    await client.close()
                except Exception:  # noqa: BLE001
                    pass
            jlog("stopped")
    try:
        asyncio.run(_main())
    except (KeyboardInterrupt, asyncio.CancelledError):
        pass
