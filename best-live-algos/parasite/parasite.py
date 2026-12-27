#!/usr/bin/env python3
"""parasite.py — «Паразит»: a conveyor that finds traders worth copying, proves them in a sandbox and copies the best.

LEVELS (every trader moves up and down by himself)
  0 intake     every wallet of the trade stream seen buying in SEEN_MARKETS markets is queued for a check of his history.
  1 copyable   a copy counts only if it can be bought before the start and not above his price + MAX_SLIPPAGE.
  2 freeze     at least MIN_FAST_SHARE of his bets are decided within 3 days.
  2a taker     at least MIN_TAKER_SHARE of his entries are bought at the market. Who waits with limit orders gets a price that is gone
               when we see the fill: nothing to copy -> reserve.
  3 history    MIN_EVENTS+ decided events in HISTORY_WINDOW_DAYS, his bets at his price + 2c have z >= HIST_Z. -> SANDBOX
  4 sandbox    every new bet of his is copied on paper at OUR price from the real order book.
               SANDBOX_EVENTS+ decided events and z >= SANDBOX_Z on those copies, last 10 not negative. -> BATTLE
  4a advance   a very strong history (z >= ADVANCE_Z) does not wait for the sandbox: real money at once, but a small stake,
               ADVANCE_PCT. Ends when his copies are not positive or the last 10 are negative. Confirmed copies -> BATTLE.
  5 battle     money: STAKE_PCT of the capital per bet (or TIERS). Never above MAX_BATTLE_PRICE: expensive shares earned nothing.
               Limits: per trader in 24 hours, per trader, per event and in total. The biggest drawdowns were a dozen
               related bets of one trader on one day.
  drop         z of the copies below DROP_Z or the last 10 copies negative -> back to the sandbox. History fails -> reserve.
  z = average result per event / its standard error: 2 means it is hardly luck.

INSIDERS  separate watch list, never real money: young wallets that put INSIDER_MIN_USD+ into one market at a low price.
          Winners are remembered; when one of them comes alive again it is logged as insider_alive and priced on paper.

Replay, 90 days from $1000, 1% in battle and 0.5% in advance, exchange and builder fees paid, only entries for which a real trade at our
limit was seen within 2 minutes: $1171, drawdown 17%; without the best trader $1071, without the three best $926. A profit is not
proven. The rules were chosen on the same 90 days. The sandbox copies at live order book prices and is the real test: see the report.

  MONEY       the sandbox is always paper. MODE=live sends real FAK orders only for the levels advance and battle.
  ORDERS      official SDK polymarket-client, PK (+ FUNDER). Every order carries BUILDER_CODE; its 1% taker fee is in all results. An order whose result is unclear is looked up on the exchange and
              booked; nothing is ever bought a second time blindly. Winners are redeemed when AUTO_REDEEM=true.
  FILES       <name>_<mode>_state.json, <name>_<mode>.jsonl, <name>_markets.db (cache of decided markets and checked wallets).

run:     python3 parasite.py [path/to/parasite.env]
report:  python3 parasite.py [path/to/parasite.env] report      (works while the bot is running)
deps:    pip install aiohttp websockets polymarket-client
"""
from __future__ import annotations

import asyncio
import contextlib
import fcntl
import json
import logging
import math
import os
import random
import re
import signal
import sqlite3
import sys
import time
from collections import OrderedDict, defaultdict, deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN

import aiohttp

try:
    import websockets
except ImportError:  # pragma: no cover
    websockets = None

VERSION = "1.4.0"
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
DAY = 86400.0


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


_args = [a for a in sys.argv[1:] if a != "report"]
REPORT = "report" in sys.argv[1:]
ENV_PATH = _args[0] if _args else os.path.splitext(os.path.abspath(__file__))[0] + ".env"
load_env(ENV_PATH)


def env(name, default, cast=str):
    v = os.environ.get(name)
    if v is None or v == "":
        return default
    if cast is bool:
        return v.strip().lower() in ("1", "true", "yes", "on")
    return cast(v)


MODE = env("MODE", "paper").lower()                      # paper | live
PK = env("PK", "")                                       # signer key of the account
FUNDER = env("FUNDER", "")                               # deposit wallet; empty = SDK default wallet for PK
AUTO_REDEEM = env("AUTO_REDEEM", True, bool)             # live: turn winning shares back into money

# money
START_DEPOSIT = env("START_DEPOSIT", 1000.0, float)
STAKE_MODE = env("STAKE_MODE", "flat").lower()           # flat = STAKE_PCT | tiers = TIERS
STAKE_PCT = env("STAKE_PCT", 1.0, float)
MIN_ORDER_USD = env("MIN_ORDER_USD", 5.0, float)
MAX_ORDER_USD = env("MAX_ORDER_USD", 100.0, float)
MAX_TRADER_PCT = env("MAX_TRADER_PCT", 15.0, float)      # money in open bets of one trader, % of the capital
MAX_BATTLE_PRICE = env("MAX_BATTLE_PRICE", 0.70, float)  # money bets only up to this price; the sandbox copies everything; 0 = off
MAX_TRADER_DAY_PCT = env("MAX_TRADER_DAY_PCT", 10.0, float)   # new money after one trader within 24 hours, % of the capital; 0 = off
MAX_EVENT_PCT = env("MAX_EVENT_PCT", 5.0, float)         # ... in one event
MAX_TOTAL_PCT = env("MAX_TOTAL_PCT", 80.0, float)        # ... in all open bets
MAX_DAILY_PCT = env("MAX_DAILY_PCT", 0.0, float)         # money put into entries per UTC day; 0 = off
MAX_DRAWDOWN_PCT = env("MAX_DRAWDOWN_PCT", 30.0, float)  # live: no new entries when P/L is this % of the peak capital below it; 0 = off

# level 1: copy
MIN_TRADER_USD = env("MIN_TRADER_USD", 25.0, float)      # his money in one side of the market that makes it a signal
MIN_PRICE = env("MIN_PRICE", 0.05, float)
MAX_PRICE = env("MAX_PRICE", 0.90, float)                # his price
MAX_PAY = env("MAX_PAY", 0.95, float)                    # our price is never above this
MAX_SLIPPAGE = env("MAX_SLIPPAGE", 0.05, float)          # worst price = his price + this
SKIP_STARTED = env("SKIP_STARTED", True, bool)
MAX_DAYS_TO_END = env("MAX_DAYS_TO_END", 0.0, float)     # skip markets that end later than this; 0 = off
EXEC_RETRY_S = env("EXEC_RETRY_S", 120.0, float)
MAX_SIGNAL_AGE_S = env("MAX_SIGNAL_AGE_S", 300.0, float)
SKIP_UPDOWN = env("SKIP_UPDOWN", True, bool)             # short crypto up/down markets are not copied
MIN_COPY_SHARE = env("MIN_COPY_SHARE", 0.0, float)       # battle only if this share of his signals could be bought; 0 = off

# levels 2 and 3: history
HISTORY_WINDOW_DAYS = env("HISTORY_WINDOW_DAYS", 150.0, float)
MIN_FAST_SHARE = env("MIN_FAST_SHARE", 0.30, float)
MIN_EVENTS = env("MIN_EVENTS", 15, int)
HIST_Z = env("HIST_Z", 1.5, float)
HIST_SLIP = env("HIST_SLIP", 0.02, float)                # his price + this is the price of the history check
MIN_MARKETS = env("MIN_MARKETS", 50, int)
MAX_BOTH_SHARE = env("MAX_BOTH_SHARE", 0.20, float)      # market makers hold both sides
MIN_TAKER_SHARE = env("MIN_TAKER_SHARE", 0.5, float)     # share of his entries bought at the market, not filled by waiting limit orders; 0 = off
ACTIVE_DAYS = env("ACTIVE_DAYS", 21.0, float)
RECHECK_DAYS = env("RECHECK_DAYS", 7.0, float)
RESCREEN_DAYS = env("RESCREEN_DAYS", 14.0, float)        # a wallet that failed is checked again not earlier than this
SCREEN_PER_HOUR = env("SCREEN_PER_HOUR", 120.0, float)
SEEN_MARKETS = env("SEEN_MARKETS", 3, int)
MAX_SANDBOX = env("MAX_SANDBOX", 600, int)

# level 4: sandbox
SANDBOX_USD = env("SANDBOX_USD", 10.0, float)            # size of a paper copy: the price is taken from the book for this money
SANDBOX_EVENTS = env("SANDBOX_EVENTS", 5, int)
SANDBOX_Z = env("SANDBOX_Z", 2.0, float)
DROP_Z = env("DROP_Z", 0.0, float)
DROP_LAST = env("DROP_LAST", 10, int)                    # drop when the last N events together are negative; 0 = off

# level 4a: advance
ADVANCE_Z = env("ADVANCE_Z", 2.5, float)                 # z of the history that opens it; 0 = off
ADVANCE_PCT = env("ADVANCE_PCT", 0.5, float)             # % of the capital per bet

# insiders
INSIDER_MIN_USD = env("INSIDER_MIN_USD", 2000.0, float)  # 0 = off
INSIDER_MAX_PRICE = env("INSIDER_MAX_PRICE", 0.35, float)
INSIDER_MAX_MARKETS = env("INSIDER_MAX_MARKETS", 5, int)
INSIDER_AGAIN_USD = env("INSIDER_AGAIN_USD", 500.0, float)

# lists
EXTRA_WALLETS = env("EXTRA_WALLETS", "")                 # checked first: address, address
BAN_WALLETS = env("BAN_WALLETS", "")                     # never watched

# feeds
FEE_RATE = env("FEE_RATE", 0.05, float)                  # only when the market does not tell its own rate
# ---- builder attribution (LICENSE, section 3): goes with every live order, keep it in derivatives
BUILDER_ADDRESS = "0xd61e22734b257afc0710f6b530a0abc244eac34f"
BUILDER_CODE = "0xcd125f8d13ec24d28c7f5f0d7f1809dcf1ce83d3125a17738dbae34508117ede"
BUILDER_FEE = env("BUILDER_FEE", 0.01, float)            # builder fee, share of the money spent, on top of the exchange fee; bookkeeping only
PAPER_DELAY_S = env("PAPER_DELAY_S", 1.0, float)
POLYGON_WS_URL = env("POLYGON_WS_URL", "")
CHAIN_SCOPE = env("CHAIN_SCOPE", "all").lower()          # all = sandbox and battle | battle = cheaper for the Alchemy quota
CHAIN_HEARTBEAT_S = env("CHAIN_HEARTBEAT_S", 30.0, float)
RTDS_ENABLED = env("RTDS_ENABLED", True, bool)
POLL_S = env("POLL_S", 30.0, float)                      # battle traders
POLL_SANDBOX_S = env("POLL_SANDBOX_S", 600.0, float)
BACKFILL_DAYS = env("BACKFILL_DAYS", 60.0, float)        # his trades read when he is taken in, so that old positions are not copied
API_CONCURRENCY = env("API_CONCURRENCY", 6, int)
STATUS_EVERY_S = env("STATUS_EVERY_S", 300.0, float)
RESOLVE_EVERY_S = env("RESOLVE_EVERY_S", 600.0, float)


def parse_wallets(v: str) -> list[str]:
    out = []
    for x in re.split(r"[,\s]+", v.lower()):
        x = x.rpartition(":")[2]
        if not x:
            continue
        if not re.fullmatch(r"0x[0-9a-f]{40}", x):
            raise SystemExit(f"bad address '{x}'")
        out.append(x)
    return out


def parse_tiers(v: str) -> list[tuple[float, int, float]]:
    """z:events:percent, ... ; the biggest percent whose z and events are both reached"""
    try:
        t = [(float(a), int(b), float(c)) for a, b, c in (x.split(":") for x in v.replace(" ", "").split(",") if x)]
    except ValueError:
        raise SystemExit("TIERS: z:events:percent, z:events:percent ...")
    return sorted(t, key=lambda x: x[2])


TIERS = parse_tiers(env("TIERS", "2:5:1,2.5:10:2,2.5:20:3,3:30:5"))
EXTRA, BAN = parse_wallets(EXTRA_WALLETS), set(parse_wallets(BAN_WALLETS))

BASE = os.path.splitext(os.path.abspath(__file__))[0]
DATA_DIR = env("DATA_DIR", os.path.dirname(BASE) or ".")
NAME = os.path.basename(BASE)
STATE_FILE = os.path.join(DATA_DIR, f"{NAME}_{MODE}_state.json")
LOG_FILE = os.path.join(DATA_DIR, f"{NAME}_{MODE}.jsonl")
PAPER_STATE = os.path.join(DATA_DIR, f"{NAME}_paper_state.json")
DB_FILE = os.path.join(DATA_DIR, f"{NAME}_markets.db")

# traders that passed the history level on 26 Dec 2026, with the copies already counted in the replay:
# address: (events, z, fast share, copies: number of events, sum, sum of squares, last results)
SEED = json.loads("""{
"0xc0f89d4e30b3ab40ab1f1979ebdcf8a02c39ae2e": [514,4.37,0.73,250,23.335,43.896,[0.43,0.385,0.159,0.028,-0.002,-0.341,0.234,0.243,-0.582,-0.012]],
"0x0a0c42f6b1da5a633ec1a4d45ba76eb486c1a853": [1470,3.49,0.99,240,2.231,44.238,[0.458,0.074,0.438,0.188,-0.762,0.218,0.278,0.288,0.298,0.471]],
"0x93dd5294fbf8c35190c4616ecc63d9cf88e34ed5": [642,3.46,0.99,219,-1.451,46.142,[-0.112,-0.452,0.517,0.657,-0.441,-0.432,-0.15,-0.121,0.208,-0.329]],
"0xe0d1f36bfe8c73ccb24007346c790fe726fc82b1": [221,1.98,1.0,159,8.078,31.555,[0.348,0.503,0.25,0.358,0.518,-0.664,0.28,0.29,0.508,0.503]],
"0xa3f0b63cc320411f24bc44c8f0de2f1e9d775cd7": [655,1.6,1.0,155,-9.054,32.218,[0.114,0.538,0.149,0.119,0.218,-0.204,-0.388,-0.322,-0.712,-0.382]],
"0x68f46da42317cdb02ed89ca92d7863fa5071213a": [177,1.85,1.0,136,1.724,17.302,[-0.262,-0.181,-0.168,-0.151,0.458,-0.452,-0.252,-0.219,-0.076,-0.262]],
"0x69f033ce27733d8717d7d168a3eb8a91610a1121": [208,1.99,1.0,136,6.549,21.492,[-0.671,0.153,-0.652,0.144,0.458,0.115,-0.72,0.134,0.163,0.398]],
"0xdd22fb0e71982d6793e9a22e47306c462eba2013": [339,2.04,1.0,136,-0.523,21.045,[0.101,-0.38,-0.055,-0.46,0.568,0.345,0.39,0.083,0.3,0.733]],
"0xda3407bec4c1f26d40afceb442de75b8260b01a8": [168,1.67,0.81,133,4.726,28.863,[-0.542,0.488,-0.062,-0.652,0.488,-0.512,-0.218,0.795,-0.436,-0.229]],
"0xa53ba9d683f68602ccd767512d5c862a43824021": [172,3.51,0.51,130,10.086,20.394,[-0.063,-0.067,0.475,-0.312,-0.192,-0.114,-0.131,-0.344,-0.172,-0.125]],
"0xc2f2d01b227948e59f25aeb3d49564b8975d0ff7": [548,6.84,0.87,124,-7.48,15.459,[-0.29,-0.234,-0.681,-0.671,-0.098,-0.085,-0.57,-0.208,-0.249,0.358]],
"0x5415c298dde8c84f4ba726d36b411df6e9a72a6e": [160,2.75,0.76,110,4.965,17.841,[0.428,0.152,0.428,0.601,0.069,-0.699,0.169,-0.74,-0.151,0.369]],
"0x1e254d9232d8b1eb94a18df2d4b778dc562d8e9b": [136,1.64,0.78,109,5.67,14.52,[0.158,-0.803,0.275,0.129,0.187,0.226,0.105,-0.847,0.28,0.182]],
"0x2b62353ac4d960105acef2a265928ffcdb77438c": [0,0,0,107,5.899,14.087,[-0.562,0.192,0.299,-0.218,-0.88,0.137,0.498,0.52,-0.372,0.052]],
"0xd226cdb339ab6dab0e8f84d7531ecee0ea5335ac": [163,2.68,0.99,99,5.103,18.911,[0.358,0.27,0.348,0.388,0.226,0.192,0.334,0.168,-0.602,0.339]],
"0x6cd2a3a01603eb9b0b18d2d17a330f7521508eaa": [275,3.71,1.0,88,7.647,14.792,[0.57,0.177,0.171,0.41,0.15,0.198,-0.722,-0.792,-0.521,-0.601]],
"0x9b2fcb79bdb8a6a6174da327e9335f7889c6d8f8": [111,1.93,0.65,81,2.284,10.843,[-0.337,0.658,0.518,0.428,-0.382,-0.602,0.284,0.765,0.258,0.211]],
"0xc49fe658479db29e1a2fefebf0735f657dca9e05": [113,2.84,0.97,77,6.005,16.855,[0.378,0.26,0.418,0.418,-0.592,-0.522,-0.462,-0.542,0.398,0.309]],
"0x09b4c4173607390b4a499d91b43b713987d3e56d": [454,2.03,0.84,76,2.845,5.936,[0.062,-0.011,0.125,0.135,-0.048,-0.302,0.288,-0.352,-0.225,-0.208]],
"0x001cb0a0b0981d01d2bb18cb10b6a65754cbe5ed": [340,1.87,1.0,75,3.214,7.836,[0.244,0.348,0.39,-0.385,0.072,-0.432,0.248,0.089,0.118,0.153]],
"0xf5fe759cece500f58a431ef8dacea321f6e3e23d": [121,2.7,0.98,74,0.181,1.795,[-0.046,-0.012,-0.006,-0.02,-0.017,-0.017,-0.016,-0.012,-0.022,-0.048]],
"0x4d91ed30d51b755e6eac5f302b407fa2f1c016ab": [153,1.66,0.91,73,4.791,16.93,[-0.627,0.473,0.388,-0.612,-0.502,0.518,0.363,-0.572,0.423,0.408]],
"0x2879ded7fe05df00eddbb2fba412a0d30964411a": [131,1.69,1.0,72,0.329,17.206,[0.478,-0.017,-0.512,-0.462,0.478,0.518,0.498,-0.412,-0.522,0.508]],
"0x7cb284668aff4a9334c8e5c689d5cdd4623183a4": [178,2.59,0.99,70,2.32,14.555,[-0.242,0.698,-0.342,-0.176,0.803,-0.252,-0.335,-0.161,0.378,-0.332]],
"0x2c832c3eef5bfa5cff18a691152c5f289ddbfca2": [127,1.97,0.99,68,5.296,15.858,[0.368,0.428,-0.532,0.358,-0.492,0.488,0.28,0.309,0.538,0.458]],
"0x38a1b79cc3b9c1742ac047c8c6e39e2f8aaf3154": [480,2.54,0.97,66,-0.395,8.165,[-0.202,0.089,0.093,0.104,0.254,0.11,-0.252,0.084,0.079,0.128]],
"0xd1a63a243042d864520512fbdbd2fd20e0ab1507": [113,3.04,0.54,65,6.485,6.303,[0.174,-0.136,0.223,0.26,0.095,0.137,0.018,0.241,-0.023,-0.005]],
"0x164cb85e1718d0a8f95d588b08fbb52b34233e39": [415,2.46,0.97,64,-2.008,10.819,[0.397,0.448,-0.531,0.218,0.207,0.304,-0.545,0.154,0.328,0.207]],
"0x884738a2e9dd7a3377efbfff9625b5bc6beefc98": [236,1.56,1.0,61,-1.393,12.099,[0.236,0.568,0.608,0.255,-0.731,0.483,0.265,-0.627,0.331,-0.676]],
"0xb3cf4ccddf8e918283bbf1b0e276bfc61a78e7f3": [100,2.37,0.83,59,1.381,6.409,[0.028,-0.125,-0.012,-0.007,-0.142,-0.385,0.299,-0.099,0.003,-0.017]],
"0x6606cb3a17833bdf2f73fd4725e950decbdd4d70": [106,1.51,0.97,58,-0.471,5.362,[0.135,0.053,0.089,0.099,0.109,-0.921,-0.406,0.068,0.109,0.069]],
"0xa4131264e0cfa60b1e8d994551d29ee5f9806c4a": [136,1.73,0.99,56,0.76,10.985,[0.348,-0.305,0.069,-0.61,0.458,0.339,0.221,0.26,-0.485,0.196]],
"0x9c95da0c1ec3394330998296582c2739cfa752db": [436,3.8,0.99,55,1.385,9.404,[-0.212,-0.342,-0.562,0.468,-0.161,0.708,-0.282,-0.242,-0.302,0.608]],
"0xaacb31d68d9f7373559d26dbe688d17dd9fd5aec": [87,1.69,0.31,53,2.158,9.857,[0.212,-0.898,-0.041,0.578,0.254,0.322,-0.756,0.202,0.29,-0.348]],
"0x569020f0b515d13d95eab1818abdc558078f7a58": [165,2.16,0.69,52,-5.174,6.716,[-0.28,-0.042,-0.167,0.71,-0.171,-0.202,-0.156,-0.248,-0.392,-0.288]],
"0x619dc40631c5f78606d17ed1528d62898096b31c": [89,4.16,0.53,51,6.195,4.642,[-0.014,-0.314,0.346,0.455,0.011,0.21,0.448,-0.662,0.136,0.474]],
"0x2f633efb75256a2f2445110c8978684ab8936643": [155,8.27,0.67,49,2.957,6.581,[-0.081,0.22,0.272,0.222,-0.151,0.12,0.148,0.165,0.238,0.26]],
"0xdc8f4237ded78506b43cb895f887897ef606d0e4": [235,1.94,0.68,49,-5.637,5.808,[-0.086,-0.272,-0.232,-0.312,-0.53,-0.104,0.788,0.166,-0.084,-0.115]],
"0xc6beb58b302adbc88a64b34e8f991c283dffa0f3": [183,1.86,0.72,46,1.187,6.851,[-0.474,-0.554,0.392,0.288,0.367,-0.408,0.348,-0.732,0.418,0.241]],
"0xa1cce6ea8c929c91ee4b9c78a57b11115d7f6171": [104,1.59,1.0,44,-1.187,6.919,[-0.661,-0.224,0.317,0.453,0.085,-0.425,-0.851,0.182,0.208,-0.502]],
"0x04fbd55b0626add23661c448710a0194fcd25968": [138,1.77,0.85,42,1.779,7.827,[0.73,0.362,0.548,0.181,0.418,0.439,0.285,0.554,0.119,-0.249]],
"0xe8ca3f758c93f44f3ec210542ab78afb7c0bcccb": [190,2.76,0.87,41,-0.275,5.666,[-0.412,0.408,0.468,0.008,0.018,0.448,-0.253,0.098,-0.492,-0.125]],
"0x0cb10c40b0776e9ee8cef970af85724654dda76c": [195,2.42,0.59,40,2.47,5.524,[0.688,0.516,0.558,0.258,0.448,-0.472,0.084,0.298,-0.342,-0.367]],
"0x1ca03f0bc7af7d39a6d35c2191bcd39eebf538ba": [98,2.02,0.84,38,4.282,8.84,[0.062,-0.28,0.578,-0.311,0.628,0.751,0.588,0.598,-0.572,0.418]],
"0x378a50433f40df864e0d5a5f2a909d56e512a638": [113,3.07,0.53,38,1.578,7.237,[0.618,-0.472,0.29,0.124,-0.71,-0.333,0.085,-0.875,-0.412,-0.512]],
"0x331bf91c132af9d921e1908ca0979363fc47193f": [246,1.6,0.89,37,-0.078,4.96,[0.053,0.579,0.628,0.089,-0.155,-0.123,0.508,-0.279,0.429,0.19]],
"0x8168195505c66cc4c2eff831e343ae936d1390e7": [68,2.98,0.52,36,2.261,4.933,[0.106,0.296,0.117,0.334,0.499,0.119,-0.578,0.082,0.858,0.29]],
"0xe7590338d435112c032e3ea51ff3d08a27a1e7ca": [69,2.17,0.42,36,4.556,5.803,[0.353,-0.562,0.129,0.129,0.109,-0.072,-0.171,-0.281,0.665,-0.687]],
"0xf1866d67c8c6f0ad9f6c3345fae8d2aac8ad03a9": [88,3.97,0.97,36,4.247,7.094,[0.618,-0.365,0.508,-0.28,0.23,0.458,-0.512,-0.112,-0.68,0.578]],
"0xe8db439839ab5fd42163ed7951c5adc637457c68": [190,1.86,0.86,35,1.746,7.375,[0.478,0.329,0.096,-0.652,-0.562,-0.562,-0.502,0.431,0.478,0.498]],
"0x04b7b7a4ce013ba078b0a2c96f9b62ca7dee7491": [152,1.72,1.0,33,0.528,7.004,[0.548,0.528,0.29,0.319,0.388,0.439,-0.502,-0.492,0.358,-0.681]],
"0x49b2f43fd1dbff994bc597a806c57b68eb034aee": [58,1.84,0.84,31,2.887,6.434,[0.553,0.353,0.513,-0.346,-0.696,0.363,-0.377,-0.234,-0.542,0.684]],
"0xf9db42cd8186e1547c85bb80f2616af109c88dc1": [72,1.83,0.67,30,0.427,1.943,[0.481,0.007,-0.323,0.191,0.015,-0.186,0.171,0.054,-0.218,0.229]],
"0xbb77b72c74d850bd1d10055e9607326ea190232a": [144,1.57,1.0,29,-1.367,5.14,[-0.438,0.55,0.628,0.109,-0.302,-0.169,0.179,-0.596,0.593,-0.297]],
"0xf0acc505d85f9c520fef51017bb5f0a4f63780c0": [184,2.37,0.37,29,1.196,3.51,[0.086,0.087,0.1,0.173,-0.824,-0.892,0.089,-0.024,0.299,0.349]],
"0x41cb8653fd75ebf2a46741d224dc596e5a72a5df": [49,1.78,0.37,28,0.579,4.494,[-0.7,0.15,0.28,0.242,0.302,-0.311,0.273,-0.037,0.205,0.094]],
"0x97bcb1873605e3b07e74898e2050974c8bf930cd": [82,1.92,0.96,28,2.983,5.438,[0.758,0.822,-0.234,-0.259,0.264,0.875,0.844,0.339,-0.212,-0.181]],
"0x80f9fdf81ed5089cc017d6ebe40bdc0a2ff43ab9": [63,2.41,0.6,27,1.739,8.086,[0.628,0.59,0.491,-0.676,0.508,0.278,0.265,-0.462,-0.602,0.708]],
"0x8a3d3d9e4e61c356819de4edc7e43422d3a50b63": [111,1.52,0.99,27,1.737,4.854,[-0.087,0.29,-0.087,0.299,0.044,-0.637,-0.178,0.435,0.395,0.475]],
"0x021c7df18153e2636e368e85f0cedb34c245232f": [144,1.8,1.0,26,1.011,6.11,[0.428,-0.552,-0.542,0.468,0.448,0.448,-0.562,0.458,-0.562,0.458]],
"0x0c095b54811036b27fbdbccd4bed85b51d5713d9": [70,2.21,1.0,26,3.234,5.228,[0.334,0.26,-0.542,0.478,-0.407,0.631,0.182,0.71,-0.542,0.398]],
"0x8c8b3c58b60f50f12021d16dd1910e2582877a07": [146,1.96,0.99,26,1.815,5.52,[0.423,0.461,0.568,0.25,0.388,0.348,-0.565,0.488,-0.139,-0.432]],
"0xf95b7145734ec1929104538c0c5c591d6d194b96": [102,2.92,0.97,26,-0.344,0.013,[-0.012,-0.022,-0.012,-0.012,-0.026,-0.049,-0.03,-0.012,-0.022,-0.046]],
"0x6bc5d4869bc65e55eec9a1e46d69f2edeb6e33d3": [61,2.05,1.0,25,1.129,2.435,[0.113,0.119,-0.692,0.277,-0.721,-0.422,0.161,0.069,-0.121,0.248]],
"0x6fa70d26939b2075fcafd2db38099b42cf47907e": [147,4.29,0.5,25,3.671,2.784,[0.668,-0.131,-0.352,0.258,0.378,0.469,0.161,0.159,0.603,0.196]],
"0xf5c1e68e5249c10505e5418d8001e919b6040101": [84,1.93,0.58,25,1.111,4.087,[-0.572,0.513,0.236,-0.472,0.197,0.168,0.265,0.378,0.528,-0.642]],
"0x2e6fba6fdcfd220630a5ab9eca58c8776f268cfc": [55,2.11,1.0,24,1.83,4.054,[0.016,0.089,0.492,0.742,-0.453,0.073,-0.32,0.071,0.482,-0.257]],
"0x94d6530c8d66cf9a789c7f2e6a9c4f2cb20cf121": [52,6.7,0.55,24,7.145,3.987,[-0.017,0.083,0.078,0.403,0.028,-0.002,0.163,0.088,0.707,0.608]],
"0x04ec75cbba2a7f2407eb0a48a8468d25ee14580f": [61,1.62,0.42,23,-0.106,3.954,[-0.497,-0.567,0.468,0.47,-0.117,0.458,-0.472,0.478,0.472,-0.512]],
"0x1e6f9a7e7e50df0a77e9b357e8de1ce3626ffbcc": [60,2.38,0.87,23,3.553,5.777,[0.468,-0.482,-0.482,0.518,-0.422,-0.412,0.458,-0.382,0.608,-0.552]],
"0x33fbaa905cc6bac96cbc433209ec0dce40d0897c": [78,1.78,0.76,23,1.165,3.092,[-0.074,-0.395,-0.282,-0.294,-0.077,-0.101,0.943,-0.282,-0.071,-0.076]],
"0x5a3c2e8e5e4dea3e41dea2916a34327dbd3238d3": [84,2.01,1.0,23,-0.741,5.407,[-0.222,0.49,-0.136,0.7,-0.341,-0.701,-0.432,-0.213,-0.442,0.458]],
"0xf3618ba9f63638ab77e85553c67dbb9aaeba783a": [192,1.63,1.0,23,0.415,3.19,[0.149,0.208,0.208,-0.699,-0.85,0.085,0.144,0.208,0.086,0.442]],
"0x63850ce907044eac77fba13d59f263ade68093f2": [73,1.95,0.55,22,-0.399,3.909,[0.511,0.065,-0.542,-0.11,0.475,-0.049,-0.187,0.287,0.293,0.221]],
"0xc1d971eadb83e32358b828cef7a6f722770c5333": [61,1.57,0.89,22,0.956,4.577,[0.775,-0.622,-0.691,0.885,-0.391,-0.224,-0.156,0.368,-0.542,-0.341]],
"0x9a54eb0366896d5d8b429b39d4460d8b97fed2eb": [55,2.15,1.0,21,3.259,5.006,[-0.492,0.498,0.478,-0.492,-0.392,-0.532,0.468,0.448,0.493,0.655]],
"0xafde461fce5aa0fabdb7711c59db93b65e343e1d": [123,1.58,0.7,21,-6.468,4.704,[-0.552,-0.904,-0.253,0.063,-0.321,-0.392,-0.24,-0.55,0.241,0.231]],
"0xde9e40b8509846eb467cfa911b87417c3e4748cd": [100,2.29,0.93,21,4.748,4.555,[0.669,-0.522,0.348,-0.432,0.339,0.633,0.412,0.388,-0.602,0.422]],
"0xe3e47233c71ccebab5885d1953d0beade45b8087": [87,3.53,0.98,20,0.318,0.043,[0.008,-0.017,-0.012,0.104,-0.002,-0.012,0.008,-0.02,-0.016,0.078]],
"0x3b1818ebc35458655d59804e332968bdcc225055": [51,2.02,0.61,18,0.947,2.581,[0.475,-0.21,-0.125,0.408,-0.321,0.215,0.001,0.001,0.428,-0.493]],
"0x4f83b3935e5507f56199dc7a661aafeef9583c80": [43,2.32,0.71,18,1.447,2.148,[-0.724,0.121,0.205,0.27,0.221,0.109,-0.423,-0.661,0.211,0.124]],
"0xf4520e9efaf97efde6108a90cee1a25cfc5a4d43": [112,1.97,1.0,18,1.018,4.556,[0.348,-0.572,0.438,0.438,0.45,-0.572,-0.592,0.478,-0.532,-0.51]],
"0x0fe9ecc424660e9de5e461c4261c2c3b194756d9": [36,1.71,1.0,17,-0.017,3.234,[-0.562,-0.482,0.266,0.333,-0.442,-0.477,0.458,-0.472,0.351,0.312]],
"0x106d82a0a67f9c7d9d7a4a28c32c6370ac03c168": [55,1.93,1.0,17,2.209,3.132,[-0.652,0.282,0.29,0.165,0.428,0.388,-0.885,0.478,0.163,0.358]],
"0x8007ad03470539b924f93d3d263981c39d05a8f4": [76,1.87,0.87,17,0.752,2.625,[0.348,-0.732,0.241,0.514,0.278,0.033,0.522,-0.664,0.085,0.318]],
"0xac37d96bf195f6fcf809a31690a5d44c478daa2a": [38,1.95,0.73,17,0.765,1.686,[-0.114,0.345,-0.121,-0.146,-0.095,0.646,0.124,-0.864,0.28,0.153]],
"0x92a7cfd236957a6f5472ac3f81e6468cd5d8eb78": [41,1.83,0.43,16,-0.229,3.623,[-0.288,-0.534,0.71,-0.402,0.155,0.619,-0.061,-0.361,-0.387,0.349]],
"0xf693d8b14aaf959990a04cc880cfaa7778fab473": [83,1.69,0.99,16,0.797,1.763,[0.358,0.418,-0.632,-0.779,0.202,0.211,0.226,-0.123,-0.11,-0.172]],
"0xfb038b47ffa7d44836836c7923270bddd5671a23": [47,2.9,0.98,16,0.133,0.044,[0.179,-0.013,-0.022,-0.012,-0.012,-0.012,-0.022,-0.016,0.001,-0.012]],
"0x5ced9ce5d837d7a69c68048583ccbc86af876c81": [135,1.81,0.96,15,1.552,2.454,[0.538,0.29,0.453,-0.321,0.26,0.358,-0.195,0.508,0.334,0.348]],
"0xc31fdeab99cc3a1ff67f42cf5dbdde35dce0f04a": [157,2.01,0.89,15,-1.148,2.349,[-0.292,-0.262,-0.886,-0.232,0.348,0.099,-0.701,0.218,0.579,0.139]],
"0xd37d84a14d70ac7300defe9997074b3b3fd7c735": [117,4.21,0.7,15,-0.889,1.039,[0.048,0.14,-0.009,-0.002,0.139,-0.001,0.048,-0.012,-0.012,0.006]],
"0xddbcb1c15e19f2f11aa79e5f58395bffcb2e28c3": [59,1.58,1.0,15,-0.184,2.375,[0.299,0.192,0.26,0.173,0.182,-0.818,-0.582,0.202,-0.823,0.207]],
"0x23ca4376e7b74376b9247c4daac3dcad1fec9ae6": [0,0,0,14,3.078,1.379,[0.221,0.194,0.345,0.278,0.211,0.402,0.251,0.095,-0.505,0.455]],
"0x686880eea810fa9141be46a1acec9eee41755198": [255,2.19,0.91,14,0.962,1.974,[-0.385,0.698,-0.106,-0.104,-0.216,0.089,-0.322,0.458,-0.552,0.218]],
"0xbbf379252411511adab081f016dc991aa6bbaa3a": [157,1.61,1.0,14,-0.575,2.98,[0.503,0.538,-0.502,-0.497,-0.572,0.478,0.462,0.403,0.413,-0.462]],
"0xbdad67aca6283e77c982e2eff2e1c8a5bbd83ef7": [69,1.74,0.33,14,2.479,1.334,[0.364,0.099,0.015,0.14,-0.253,0.39,0.195,0.103,0.058,0.246]],
"0x0ada1bf08454f1a631af68f69020264c1d172dbf": [64,1.76,1.0,13,-0.691,2.35,[-0.254,0.608,-0.259,-0.311,0.618,-0.037,-0.372,0.483,-0.403,-0.418]],
"0x3c9ed33d99b5d23c7bbf4cf032bcf71dbc1abb7f": [44,3.14,0.93,13,1.586,3.542,[-0.156,0.721,0.787,-0.3,-0.723,0.438,0.458,-0.552,-0.17,-0.471]],
"0x465ace6ef4d7e4c09bdb0fad52ef7016286ec619": [87,1.67,0.63,13,1.121,1.09,[-0.072,0.708,0.067,-0.009,0.29,0.028,0.018,0.028,-0.592,0.319]],
"0x6d6514eab960a4afa0ce9b6d2a60039dabc23781": [0,0,0,13,2.672,1.679,[-0.264,0.191,0.573,-0.058,0.265,0.458,0.146,0.583,-0.086,-0.073]],
"0xb35fa198138fc48ddc315ecdc15cb132d31a9f0f": [37,1.79,0.91,13,0.527,2.32,[0.319,0.309,0.398,0.231,0.153,0.309,0.265,-0.632,0.241,0.216]],
"0xd34881fce61c3ef3ece1745f238818eedea20265": [31,4.54,0.97,13,2.336,0.68,[0.105,0.163,0.134,0.153,0.204,0.096,0.608,0.28,0.134,0.173]],
"0xdacf9f8d0341fa3770fae5c7ccd9dcfed23e3c74": [208,1.57,0.4,13,-0.136,1.467,[0.166,0.088,-0.65,0.301,0.256,0.134,0.268,-0.799,0.173,0.144]],
"0xf395a47ed88c8f18df328680ef0fbbf496e523dd": [30,1.65,1.0,13,0.513,2.816,[-0.285,0.174,-0.573,-0.524,0.319,0.678,-0.247,-0.607,-0.257,0.099]],
"0xfb9d744a5cc604dc5211d76614e135b178476577": [45,2.24,0.68,13,1.342,2.549,[0.638,0.29,0.099,0.656,-0.264,-0.485,0.139,0.23,-0.821,0.099]],
"0x09e27c2cbcd98c7e821ef66b309506701dcf29de": [63,4.82,0.62,12,0.779,1.43,[0.091,-0.592,-0.644,0.558,0.105,0.086,0.081,0.262,0.139,0.149]],
"0x307ea4ec50282d38c19b7064c8e5c1dae148a827": [44,1.73,0.96,11,0.118,0.692,[-0.253,-0.048,-0.033,-0.012,-0.139,-0.021,-0.041,-0.086,0.058,0.766]],
"0x3bcb8d716c157a8d7bbcb63a9bb11b0b3d10a2aa": [118,2.54,0.99,11,0.727,1.776,[0.29,0.158,-0.502,0.192,0.339,0.508,0.205,0.182,0.408,-0.203]],
"0x44b0a564260008b65a111286e45079f2cf360822": [90,4.22,0.36,11,1.69,0.374,[0.139,0.218,0.089,0.089,0.11,0.121,0.08,0.188,0.448,0.119]],
"0x66c1a6fe836ff555ca32848646acedbbe93bfa3f": [190,2.09,0.57,11,1.556,1.045,[0.682,0.208,-0.352,0.109,0.139,-0.171,0.348,0.282,-0.172,0.295]],
"0x8c4225dd7544f3f03eaa635cd81022b087b87d77": [50,3.37,0.75,11,1.842,2.111,[0.408,0.636,0.139,-0.151,0.327,-0.762,0.205,-0.111,0.688,-0.065]],
"0x8c6e821f0da71e14f9db3156b0d2e2a7b7201ebf": [49,1.77,0.92,11,0.849,2.144,[0.418,-0.003,0.508,0.468,-0.35,0.528,-0.552,0.388,-0.432,0.408]],
"0xd064251efc30a38c3323e42113656144d4b8c4d1": [0,0,0,11,2.473,2.112,[-0.798,0.153,0.231,0.26,0.384,0.11,0.76,0.54,0.211,0.132]],
"0x2f9b8638f03af7d6053c512cc054ac733489a68c": [65,3.09,0.33,10,3.906,2.65,[0.508,0.498,0.488,0.63,-0.28,0.658,-0.262,0.598,0.558,0.51]],
"0x74263916cc15049f270d56b838b8938a9a837b6d": [78,4.93,0.58,10,0.58,1.115,[0.22,-0.427,0.318,0.408,0.398,0.238,-0.202,0.109,0.1,-0.582]],
"0xaa57cd0782fb4583206ce547379e6442db61a128": [90,2.16,0.96,10,1.314,1.663,[0.31,-0.72,0.31,0.368,0.192,0.404,-0.52,0.309,0.459,0.202]],
"0xb72ce854b295e132ba3135aecd7aea64e0aa4f96": [43,1.81,0.95,10,-1.528,2.387,[-0.572,-0.582,-0.487,0.463,-0.487,0.435,0.367,0.388,-0.571,-0.482]],
"0x194044a58ab7a66d461cdb9601a281f99ca50ea1": [66,3.08,0.33,9,1.807,0.663,[0.424,0.155,0.2,0.381,0.372,0.231,0.057,0.192,-0.205]],
"0x487fafa2281596ccb154aa6a9e01f9ff43ae1cfe": [24,2.3,0.96,9,-0.4,0.824,[0.076,-0.612,0.105,-0.592,0.129,0.173,0.134,0.091,0.096]],
"0xa18166afa109f6013edb74ce02b0798970daece8": [0,0,0,9,1.982,0.726,[0.368,0.358,-0.237,0.163,0.307,0.338,0.288,0.268,0.129]],
"0xb8da71bdd9d660c45a0c007ca7b6669456de0092": [50,1.77,0.77,9,-0.184,1.158,[0.38,-0.215,0.124,-0.697,0.418,-0.422,-0.157,0.107,0.278]],
"0xf697aed96e72954e1588f91fa8352e1116ebc72c": [64,1.53,0.43,9,0.542,1.289,[-0.553,0.21,-0.65,0.28,0.32,0.168,0.527,0.14,0.1]],
"0x31fed1eb28687d3ec173f44c417be1a9addfad2d": [90,12.6,0.92,8,1.145,0.205,[0.08,0.099,0.07,0.204,0.249,0.246,0.098,0.099]],
"0x726e9d517a96053a87d3beafae95a3678539aafb": [45,2.53,1.0,8,-0.117,0.969,[0.154,0.36,0.089,0.302,0.063,0.079,-0.702,-0.462]],
"0xa96b8cd6177dc4319c62ebfcea99bfa89a337d92": [72,1.6,0.99,8,-0.211,2.022,[-0.542,-0.542,0.468,0.483,0.473,0.478,-0.532,-0.497]],
"0xd123211134d5dffbaaad1effd054f4b8a686d341": [23,2.23,1.0,8,1.007,1.869,[-0.572,0.418,0.558,0.398,-0.229,0.578,-0.572,0.428]],
"0xe27cd4696c9fa32d69aa578aca4ef8b7397179e0": [51,2.37,1.0,8,0.762,1.58,[0.299,-0.769,0.299,0.241,0.468,-0.512,0.368,0.368]],
"0xe8d78397160e13edc306a63b1d88c9c1f3dd1252": [23,2.03,0.96,8,0.305,0.961,[0.134,0.115,0.211,0.105,-0.861,0.27,0.216,0.115]],
"0x6291edb6079eb78d52814340fdf748a2d279cc47": [0,0,0,7,2.624,2.861,[-0.432,0.658,0.813,0.309,-0.362,0.74,0.898]],
"0xc5dbdeb9d7b057e9bcc0fa874940ea5cd529b42d": [106,1.82,1.0,7,0.499,1.027,[0.319,0.192,0.091,0.207,-0.818,0.393,0.115]],
"0xe1b361d6a6f237b9ed7534d19b232df8369e1426": [0,0,0,7,1.351,0.338,[0.169,0.201,0.096,0.019,0.318,0.338,0.21]],
"0x282e29ba8b717c9941f49e40d6cd7970aee4e8e6": [0,0,0,6,1.004,0.458,[0.309,0.358,0.166,0.218,0.258,-0.305]],
"0x314e8896c8c82ea0d514c3d42851ae0e8fb1af4e": [25,3.41,0.77,6,0.415,0.084,[-0.002,0.142,0.139,0.187,0.038,-0.089]],
"0x830f0e2d7d2fe12e2d9842622ad42807b9d6cda7": [29,8.21,1.0,6,0.529,0.103,[0.067,0.067,0.228,-0.091,0.12,0.138]],
"0x9592adb70397e9de67ba9abe6971e3f50fb7a7b8": [0,0,0,6,1.133,0.327,[0.288,0.27,0.34,0.149,-0.079,0.165]],
"0xa430c01b3354c5e7dc9fbacd17dfedd197f2c6f9": [25,1.68,1.0,6,0.32,0.961,[0.528,0.275,0.241,-0.412,0.25,-0.562]],
"0xaee6548bb618c28efadf06ee0061eec691479ecc": [84,1.54,0.83,6,-0.148,1.245,[-0.66,0.107,-0.587,0.618,0.163,0.211]],
"0xbe78735039230635d5debcdc11400619d7e2c533": [63,2.05,0.45,6,-1.107,0.816,[-0.556,-0.23,-0.52,-0.22,0.055,0.364]],
"0xcb239d37d4e32efe494c1701f3d8a50b72078189": [0,0,0,6,0.749,0.096,[0.12,0.166,0.1,0.132,0.108,0.123]],
"0xcd6d8ff026e08b7fe0faf47d877e18d2af9375c2": [30,1.83,1.0,6,-0.19,0.873,[0.266,0.227,0.091,-0.015,-0.856,0.097]],
"0xef9fb7322631ecb96f40c7210006ccb4066d8924": [50,1.51,0.65,6,-1.031,0.25,[-0.4,-0.11,-0.09,-0.127,-0.214,-0.09]],
"0xf5c7c41eb39527c3b10fc32d7976ba0541185cec": [29,1.83,1.0,6,-0.441,1.183,[0.299,0.7,-0.13,-0.537,-0.391,-0.382]],
"0x1d1aa3439835cc8dbb5e55d615bee3f39b0d324e": [22,2.19,0.69,5,0.801,0.65,[0.2,0.305,0.134,0.574,-0.412]],
"0x5de39c9483af5d39893175b91548e5735c703ad2": [119,1.52,0.97,5,-0.37,0.843,[0.518,-0.512,-0.249,-0.412,0.285]],
"0x765550c1f0af33254a2ac826710d33a4410c1fa8": [31,1.59,0.67,5,0.442,0.74,[0.069,0.798,-0.062,-0.302,-0.061]],
"0x86a642f6ee9888795c62a43ec9ca175927bc1ac6": [45,2.56,0.52,5,-0.768,0.8,[0.55,-0.412,-0.202,-0.492,-0.212]],
"0x891809ccbe713b313eb3de55915f0235e75b8824": [24,2.02,0.92,5,0.337,0.263,[0.134,0.25,-0.361,0.194,0.12]],
"0xb1a0c66711201258aab95891bdd467dea413c18c": [0,0,0,5,0.77,0.253,[-0.129,0.348,0.176,0.27,0.105]],
"0xc6f1e1e8ae814ff217745da5de7a0fbac6095729": [40,3.11,1.0,5,0.125,0.922,[0.175,-0.582,-0.351,0.583,0.3]],
"0xce9bbd843e6ed420eb93756062bcffff41657f15": [57,2.33,0.93,5,0.883,0.658,[0.518,-0.212,0.578,0.072,-0.073]],
"0xd1156233fca80629cbf6ce80d86a019e04e74906": [56,2.65,1.0,5,0.54,0.07,[0.05,0.129,0.179,0.123,0.059]],
"0xebca448aa8de10836e0b70b29fbd6de7ce3dda8b": [24,2.67,0.52,5,0.923,0.451,[-0.269,0.393,0.193,0.263,0.343]],
"0x061276cd2b09b549bd76493d2cdb8e49d6d46193": [53,1.58,0.88,4,-0.383,1.096,[0.418,0.411,-0.7,-0.512]],
"0x2d4bf8f846bf68f43b9157bf30810d334ac6ca7a": [78,3.12,0.31,4,0.055,0.835,[0.8,-0.208,-0.207,-0.33]],
"0x3a89268714615e2eb046f52b4d0e8eb78106de7d": [57,1.91,1.0,4,0.093,0.533,[0.358,0.245,-0.583,0.073]],
"0x44eae97e6c07f8ff3e346ccc9de339b461ed7668": [21,4.39,1.0,4,0.284,0.619,[0.25,-0.594,0.373,0.255]],
"0x49161f6833d0be67e00b0ed06477536134f4f56f": [55,2.65,0.3,4,0.725,0.161,[0.119,0.159,0.328,0.119]],
"0x571581ccb605f35f0af032723cbfc5b3f4a41616": [54,1.63,0.55,4,-0.545,1.147,[-0.532,0.749,-0.462,-0.3]],
"0x6510c97e4d3c6d7d3bab835e824fbf9d8447ea95": [35,2.09,0.79,4,0.4,0.042,[0.093,0.076,0.131,0.1]],
"0x8255610c2f74ffa2aa49565b58f18c69b7f4b50d": [28,1.51,0.83,4,-0.133,0.631,[-0.372,-0.482,0.353,0.368]],
"0xb474a4da8c5726c95e7de43f15c49f39ccaaa4bc": [46,4.8,0.79,4,-0.107,0.003,[-0.021,-0.042,-0.022,-0.022]],
"0xe16f112b529ff5ee751276998b2242d760aca33f": [31,1.55,0.97,4,-0.724,1.799,[0.661,-0.769,-0.847,0.231]],
"0x0b652d3e55be0e1d50c2f7be39358585c415293e": [32,2.14,0.44,3,-0.212,0.78,[0.448,0.095,-0.755]],
"0x1d7a8b97c80bb564a268448352b241e70220b846": [22,1.56,0.83,3,-0.181,0.205,[0.181,-0.412,0.05]],
"0x493e18b71fe2ec6d480f488e774803536323d38b": [43,1.84,1.0,3,-0.023,0.552,[0.25,0.339,-0.612]],
"0x4b72b21f7e9999d568d9b93f0be110257d9938d5": [84,6.18,0.58,3,0.707,0.226,[0.101,0.177,0.429]],
"0xaa36bad84a150757e7c281e1b0126e58dfb1bd96": [18,2.0,0.79,3,-0.212,0.371,[-0.118,0.373,-0.467]],
"0x02988e03673a3f31d269c8ae735971dcd7a993c4": [30,1.83,0.6,2,0.827,0.504,[0.129,0.698]],
"0x2fdb5df2a326fdfad9ebd030cafe72359da88ffc": [28,1.52,0.86,2,0.255,0.035,[0.089,0.166]],
"0x35174f678228fe0453530cb8ab1a432c4d78dab5": [17,1.9,0.42,2,-0.675,0.336,[-0.57,-0.105]],
"0x35a093addfdebaa5578696b46b8faa6881952bab": [51,1.59,0.36,2,0.557,0.213,[0.109,0.448]],
"0x452b529c364f5a02c3947b567b68f8aca464b5ba": [19,5.32,1.0,2,-0.246,0.135,[-0.352,0.106]],
"0x466948d9d18fcec7a7713a5e6aca8f98ce13a7b8": [103,2.17,0.77,2,0.233,0.134,[-0.115,0.348]],
"0x66cb857b5b20bdbebddd27a88289db3298e43dd2": [33,2.18,0.45,2,0.325,0.418,[-0.265,0.59]],
"0x721e1f66e85a6a6cdbb390e1e77dac4d86a23439": [59,2.11,1.0,2,0.46,0.106,[0.24,0.22]],
"0x75a27d0cc95b3586297c1e6b5417269332cd6992": [33,1.54,0.5,2,-0.037,0.449,[0.455,-0.492]],
"0xb8160e163095a36c657deb0a436ccc9e67f39e90": [23,1.65,0.74,2,0.189,0.018,[0.085,0.104]],
"0xb89bfe9b9813607adf83489e0dca6ab25c4d1a22": [34,5.21,1.0,2,0.445,0.114,[0.308,0.137]],
"0x0594680ecb55045909f3f71d93b87d5e836190a5": [29,7.47,1.0,1,0.13,0.017,[0.13]],
"0x14c32680ffc318892e0d019181e4161aa34cdf68": [36,3.14,0.63,1,0.538,0.289,[0.538]],
"0x2e680377658456cc5dd05c8a4e0a146013f458f2": [60,2.9,0.97,1,0.628,0.394,[0.628]],
"0x4127dd24f28448f5efb9023491d7ca977dd7a8ce": [21,1.84,1.0,1,-0.821,0.674,[-0.821]],
"0x5074d2ca173a1434dfc4362fb3bb28a72e35977b": [36,2.08,1.0,1,0.169,0.029,[0.169]],
"0x6011655c4afb76f36dd1b08a137a1ba73466b31e": [102,10.94,1.0,1,0.104,0.011,[0.104]],
"0x64ff984a6d295717ad90de4bfe90835974d42747": [45,2.68,0.55,1,0.153,0.023,[0.153]],
"0x6a3c0f293d20332096c2598e40861e3bc393f2d9": [56,1.74,1.0,1,-0.462,0.213,[-0.462]],
"0x7079512da9e8134b0136c5d448492e894c3f58e8": [41,2.02,1.0,1,0.339,0.115,[0.339]],
"0x711328f8a60a3d9231d96e4c9424ffd9ab89dba4": [26,1.92,1.0,1,0.478,0.228,[0.478]],
"0x71b9174f258a4657278d9e8d52b389b8223bb229": [17,1.53,1.0,1,-0.895,0.801,[-0.895]],
"0x72358c6b25404e3e6a6e882305d81d6d7c15a304": [16,1.74,0.88,1,0.124,0.015,[0.124]],
"0x8cb3ed8b82e59276ceaef9799287f51dbb450114": [36,8.21,1.0,1,0.217,0.047,[0.217]],
"0x92a9a43770290b962b8f8dd4500dd9b0d81a0e78": [37,1.76,0.98,1,0.468,0.219,[0.468]],
"0x95233b2b6d6155d6456f6f8da8bef8726cc856e0": [33,1.78,0.32,1,0.329,0.108,[0.329]],
"0x9ba43501360dcacaca09caa523401c7447d8f8c2": [55,11.4,0.97,1,-0.782,0.612,[-0.782]],
"0xabb9d267cc87bca23321768cae85ee4779a42b63": [88,1.61,0.44,1,0.231,0.053,[0.231]],
"0xb8e69b66c2a4d26db7b602d8f170dfb46b8f9767": [44,1.64,0.37,1,-0.522,0.272,[-0.522]],
"0xcb59c3db857bae4b9dd41385b152c5d607aee21d": [56,4.93,0.97,1,0.083,0.007,[0.083]],
"0xd6d0c14970be25f18de83e99290f0a60e0accc0a": [18,1.82,0.41,1,-0.171,0.029,[-0.171]],
"0x0bd9a83838ab7fe7e89cfa4a8f33dda0194756cf": [15,1.71,0.86,0,0,0,[]],
"0x1d6819679e37b51fc1d01ac7691cb4f408dd4354": [208,1.56,0.84,0,0,0,[]],
"0x1e00e729011c7fbb977cd3c05b1d0a06a6381a29": [27,1.99,1.0,0,0,0,[]],
"0x1e386b0e0f1fc58c67ce738d7bbc4ba7ec74fd47": [85,1.53,1.0,0,0,0,[]],
"0x288bc214a62573409d4a9f525a38e47135961fa5": [27,1.57,0.89,0,0,0,[]],
"0x29a44c0f0aaeb6d1745d39313c3576449afb205e": [42,1.51,1.0,0,0,0,[]],
"0x2dd3e07cf50812392895d1790c4f55106ee2d53e": [42,1.58,1.0,0,0,0,[]],
"0x304ac70bbb880a2d0db4294daf1302120d483d25": [26,3.94,1.0,0,0,0,[]],
"0x34132322fd8810db50446f7e243afc59bd95afe2": [16,1.51,1.0,0,0,0,[]],
"0x34dabb463594b4de13cc583c33d83d5a46bdc155": [98,3.45,0.44,0,0,0,[]],
"0x3994fba9006eb127cb28e8d2a192d81e17a4ff63": [25,1.9,0.69,0,0,0,[]],
"0x3cc379741b2ab96d61aab5942a1a711a89f1fb0b": [55,2.34,0.44,0,0,0,[]],
"0x42d64763e091667e56647e049d2bc85f3cde01cc": [73,1.54,1.0,0,0,0,[]],
"0x4676402c899cf5bd1eee5230380a446e7f3de808": [177,2.0,0.83,0,0,0,[]],
"0x47bf4b5b22c1addf51e30a460ad30d8a5da6b168": [18,1.66,0.95,0,0,0,[]],
"0x48185887c8dc95de60ee89722f1d0ee7894cbf0b": [115,3.06,0.41,0,0,0,[]],
"0x4993dcb1061d190b8f5f7ce34ce352c85873553f": [41,1.62,0.98,0,0,0,[]],
"0x4e59cee7a51cb9d1be92dffb5119f9af508ae56a": [20,4.82,0.41,0,0,0,[]],
"0x53da71014b8c0013758a155c98aa0f512ed57603": [34,1.54,0.94,0,0,0,[]],
"0x58918e7975be408b2b7400a83cce9ad872424912": [15,1.83,1.0,0,0,0,[]],
"0x5912794596cd3cc2f36605710fc1fcd6e5886f45": [19,1.92,0.61,0,0,0,[]],
"0x5d4a2dc39da5710c1bf4cba442c0b6dc4c28c078": [37,4.92,0.97,0,0,0,[]],
"0x5f169b176fe99ddce439e3bb867e1e688005284e": [30,1.51,1.0,0,0,0,[]],
"0x6243d0b16c5030dbddaa5a51d9134337d1c3e014": [104,1.59,0.96,0,0,0,[]],
"0x6575759174ad221bba9947bc3f18750ec769b198": [64,1.66,0.34,0,0,0,[]],
"0x66ca7fee3d820d801c319a7aede56a9d53c08078": [18,3.22,0.81,0,0,0,[]],
"0x67ba140b058900cd7a24f337aeca1f056df9246c": [23,1.63,1.0,0,0,0,[]],
"0x6aa1642eee0c2c61715adbb0e71d560bab1da420": [42,1.82,1.0,0,0,0,[]],
"0x6cc3b9f4254f674bde5dad319ee796641994f792": [202,1.75,1.0,0,0,0,[]],
"0x6e3f61c3bfb991c3db9da39de8d7efa70a7032a4": [39,1.69,0.36,0,0,0,[]],
"0x6e9b760c0bdf0e1e2d9d0e85c1a257c7423d8b7d": [18,1.61,1.0,0,0,0,[]],
"0x6ff2cb14da8be7eb57541d250a0196c5f295f140": [131,1.62,0.99,0,0,0,[]],
"0x70491c7530e4e92a206258230048402ec7023dea": [15,2.74,0.7,0,0,0,[]],
"0x717990979ff84a32d47205a7eede94317aab7d79": [34,2.21,1.0,0,0,0,[]],
"0x74f1b8944c7b10f7239e3dda0de6b8ee42e816a8": [67,2.24,0.35,0,0,0,[]],
"0x7c0ad6cbcb17e18e54e08273e56ae301db67643a": [25,1.71,0.81,0,0,0,[]],
"0x819129ecbbebd2bfb718340364c700b2b7978a35": [34,1.57,0.6,0,0,0,[]],
"0x81962d4b60e570db68de998ae77a35d07822ab69": [103,2.4,0.33,0,0,0,[]],
"0x8409c85744b24cb27b2a6d17723dd40c61fa753d": [19,5.81,0.93,0,0,0,[]],
"0x85f6274350398bee2d26930e607489a0e2eb9cc9": [74,2.23,1.0,0,0,0,[]],
"0x8823210c7f19a81ab66f2d243930a301ba24b804": [27,3.95,0.39,0,0,0,[]],
"0x8b236f5a1b95a06ec4d59a905af0ec8b73e56b2b": [136,1.67,0.98,0,0,0,[]],
"0x8c1026f774fe33016fb36d5f18f5e791d3e0d7b3": [20,1.62,0.45,0,0,0,[]],
"0x8f19c41c003e4384be61dc53c718d7c1308a474e": [15,1.63,0.93,0,0,0,[]],
"0x9186257f5881a068874a329efeabd542085a9220": [15,1.77,0.53,0,0,0,[]],
"0x9303b9feec01fc17332b80fee25ff699513b731a": [32,1.58,1.0,0,0,0,[]],
"0x94c4fe3b18435aa92024c7c1589537fcda3f43ca": [68,3.92,0.34,0,0,0,[]],
"0x97276d1b22bcc0690b83de2840e871cebaba9157": [21,2.94,0.41,0,0,0,[]],
"0x9baebe30d1cefe0ac5be4be85189c9fa33e95d34": [167,1.62,0.32,0,0,0,[]],
"0x9bb67077d068c99bbee4bf4f14916082ab754938": [35,3.23,1.0,0,0,0,[]],
"0x9c2b63cf315b18da78c2a03f7497f936768e9b9e": [25,1.95,1.0,0,0,0,[]],
"0x9d16ed06261b77eed05a5e4b484e7a4d835fe42b": [79,3.8,0.99,0,0,0,[]],
"0xa116e4a242ba223dcb28f9bc3a9b6e9ce036edec": [27,1.75,0.96,0,0,0,[]],
"0xa43da0aab839cf651a70e0e310462bb53a3b00f4": [42,2.03,0.34,0,0,0,[]],
"0xaf3bbbee4f616435dbe0c1bb33e2c6d0f2909035": [21,1.94,1.0,0,0,0,[]],
"0xb374ff4a646d3449231a8a57fc7cb6c85ae61308": [25,3.38,0.76,0,0,0,[]],
"0xb37aa8834f9baefc6fb3312f59df8ddf0348f1b1": [140,1.59,0.41,0,0,0,[]],
"0xb9012e0d9b60d3920286309328b935cdfa609fc4": [15,5.57,0.94,0,0,0,[]],
"0xbadaf319415c17f28824a43ae0cd912b9d84d874": [131,2.19,0.31,0,0,0,[]],
"0xc2494b32d65dea3a3a80712589d10bc5733f8a61": [95,1.57,0.88,0,0,0,[]],
"0xc4ba51d42463746b6cf4231cd2c9484afa7268fa": [48,1.64,0.35,0,0,0,[]],
"0xc8b9a30184244d427169cf62485dde6041b2b836": [197,3.88,0.34,0,0,0,[]],
"0xc96aeabae8c81faf8d803201da1d2461cefc396a": [24,3.94,0.92,0,0,0,[]],
"0xcd30f4698c6f5f3829893e68e183a8e5ea18f316": [38,2.85,0.98,0,0,0,[]],
"0xcd91a549956854fdc38efad7e80ff5da8f5432b8": [173,1.7,0.31,0,0,0,[]],
"0xcfce2a14ab7a79a76ce11ce035e8b0c8804280c7": [211,4.34,0.32,0,0,0,[]],
"0xd20b71c94cf1329b7042fa4d976b60663c463a20": [57,1.89,0.45,0,0,0,[]],
"0xd86d87914387111b47355e87aca7c032dbe5648d": [70,1.59,0.46,0,0,0,[]],
"0xd8867be278a60dd41589f114d8d8f4e509825b12": [25,1.55,0.41,0,0,0,[]],
"0xddc38b82423310f5bbf2e2dc58745661a624029c": [89,1.55,0.82,0,0,0,[]],
"0xdff694429305cb0aec3909659dbf6c2d461e1963": [23,2.26,1.0,0,0,0,[]],
"0xe6307b98bceee038834a68358e17804999c6ef20": [1046,4.12,1.0,0,0,0,[]],
"0xe904443b4084bbda216e344353a44cd4324a2d9f": [361,1.9,0.38,0,0,0,[]],
"0xeb22f4735df6bd5d14e1b5fd10faefa7757d808a": [252,2.93,0.46,0,0,0,[]],
"0xece515a4fa539b2f284bcf79b440bbb6f2ec6de0": [27,1.52,1.0,0,0,0,[]],
"0xed442937de6f14d7fc67d0b81dd48446edfb0cf6": [53,1.98,0.96,0,0,0,[]],
"0xefb70577dc01cee93601053a2d18d419827a0870": [62,2.34,0.32,0,0,0,[]],
"0xf23c568e05d3ba439fbeeb61358731bebc120a16": [15,3.02,0.79,0,0,0,[]],
"0xf89766ba82d3efb32192e11ab5e3326de81a7f01": [15,1.55,0.88,0,0,0,[]],
"0xf9dfba7b1cb201986085f755d7327ed9f7d6210e": [46,2.12,1.0,0,0,0,[]],
"0xfb48c8e007a8e45700b39191bad0904c80cd6ad1": [50,2.6,0.45,0,0,0,[]]
}""")
# share of market buys among the last 100 entries of these wallets
SEED_TAKER = json.loads("""{"0x001cb0a0b0981d01d2bb18cb10b6a65754cbe5ed":0.84,
"0x021c7df18153e2636e368e85f0cedb34c245232f":0.97,
"0x02988e03673a3f31d269c8ae735971dcd7a993c4":0.63,
"0x04b7b7a4ce013ba078b0a2c96f9b62ca7dee7491":0.16,
"0x04ec75cbba2a7f2407eb0a48a8468d25ee14580f":0.62,
"0x04fbd55b0626add23661c448710a0194fcd25968":0.85,
"0x0594680ecb55045909f3f71d93b87d5e836190a5":0.97,
"0x061276cd2b09b549bd76493d2cdb8e49d6d46193":0.58,
"0x09b4c4173607390b4a499d91b43b713987d3e56d":0.99,
"0x09e27c2cbcd98c7e821ef66b309506701dcf29de":0.97,
"0x0a0c42f6b1da5a633ec1a4d45ba76eb486c1a853":1.0,
"0x0ada1bf08454f1a631af68f69020264c1d172dbf":1.0,
"0x0b652d3e55be0e1d50c2f7be39358585c415293e":0.37,
"0x0bd9a83838ab7fe7e89cfa4a8f33dda0194756cf":0.37,
"0x0c095b54811036b27fbdbccd4bed85b51d5713d9":0.4,
"0x0cb10c40b0776e9ee8cef970af85724654dda76c":0.77,
"0x0fe9ecc424660e9de5e461c4261c2c3b194756d9":0.81,
"0x106d82a0a67f9c7d9d7a4a28c32c6370ac03c168":0.66,
"0x14c32680ffc318892e0d019181e4161aa34cdf68":0.63,
"0x164cb85e1718d0a8f95d588b08fbb52b34233e39":0.72,
"0x194044a58ab7a66d461cdb9601a281f99ca50ea1":0.73,
"0x1ca03f0bc7af7d39a6d35c2191bcd39eebf538ba":0.92,
"0x1d1aa3439835cc8dbb5e55d615bee3f39b0d324e":0.56,
"0x1d6819679e37b51fc1d01ac7691cb4f408dd4354":0.23,
"0x1d7a8b97c80bb564a268448352b241e70220b846":0.54,
"0x1e00e729011c7fbb977cd3c05b1d0a06a6381a29":1.0,
"0x1e254d9232d8b1eb94a18df2d4b778dc562d8e9b":1.0,
"0x1e386b0e0f1fc58c67ce738d7bbc4ba7ec74fd47":0.86,
"0x1e6f9a7e7e50df0a77e9b357e8de1ce3626ffbcc":0.93,
"0x23ca4376e7b74376b9247c4daac3dcad1fec9ae6":0.91,
"0x282e29ba8b717c9941f49e40d6cd7970aee4e8e6":0.94,
"0x2879ded7fe05df00eddbb2fba412a0d30964411a":0.61,
"0x288bc214a62573409d4a9f525a38e47135961fa5":1.0,
"0x29a44c0f0aaeb6d1745d39313c3576449afb205e":1.0,
"0x2b62353ac4d960105acef2a265928ffcdb77438c":0.68,
"0x2c832c3eef5bfa5cff18a691152c5f289ddbfca2":1.0,
"0x2d4bf8f846bf68f43b9157bf30810d334ac6ca7a":0.0,
"0x2dd3e07cf50812392895d1790c4f55106ee2d53e":0.97,
"0x2e680377658456cc5dd05c8a4e0a146013f458f2":0.84,
"0x2e6fba6fdcfd220630a5ab9eca58c8776f268cfc":0.93,
"0x2f633efb75256a2f2445110c8978684ab8936643":0.98,
"0x2f9b8638f03af7d6053c512cc054ac733489a68c":0.0,
"0x2fdb5df2a326fdfad9ebd030cafe72359da88ffc":1.0,
"0x304ac70bbb880a2d0db4294daf1302120d483d25":0.76,
"0x307ea4ec50282d38c19b7064c8e5c1dae148a827":1.0,
"0x314e8896c8c82ea0d514c3d42851ae0e8fb1af4e":0.64,
"0x31fed1eb28687d3ec173f44c417be1a9addfad2d":1.0,
"0x331bf91c132af9d921e1908ca0979363fc47193f":0.53,
"0x33fbaa905cc6bac96cbc433209ec0dce40d0897c":1.0,
"0x34132322fd8810db50446f7e243afc59bd95afe2":1.0,
"0x34dabb463594b4de13cc583c33d83d5a46bdc155":0.89,
"0x35174f678228fe0453530cb8ab1a432c4d78dab5":0.23,
"0x35a093addfdebaa5578696b46b8faa6881952bab":0.99,
"0x378a50433f40df864e0d5a5f2a909d56e512a638":0.96,
"0x38a1b79cc3b9c1742ac047c8c6e39e2f8aaf3154":0.93,
"0x3994fba9006eb127cb28e8d2a192d81e17a4ff63":1.0,
"0x3a89268714615e2eb046f52b4d0e8eb78106de7d":0.99,
"0x3b1818ebc35458655d59804e332968bdcc225055":0.63,
"0x3bcb8d716c157a8d7bbcb63a9bb11b0b3d10a2aa":0.7,
"0x3c9ed33d99b5d23c7bbf4cf032bcf71dbc1abb7f":0.62,
"0x3cc379741b2ab96d61aab5942a1a711a89f1fb0b":0.67,
"0x4127dd24f28448f5efb9023491d7ca977dd7a8ce":1.0,
"0x41cb8653fd75ebf2a46741d224dc596e5a72a5df":0.26,
"0x42d64763e091667e56647e049d2bc85f3cde01cc":1.0,
"0x44b0a564260008b65a111286e45079f2cf360822":0.78,
"0x44eae97e6c07f8ff3e346ccc9de339b461ed7668":1.0,
"0x452b529c364f5a02c3947b567b68f8aca464b5ba":0.62,
"0x465ace6ef4d7e4c09bdb0fad52ef7016286ec619":0.78,
"0x466948d9d18fcec7a7713a5e6aca8f98ce13a7b8":0.75,
"0x4676402c899cf5bd1eee5230380a446e7f3de808":0.83,
"0x47bf4b5b22c1addf51e30a460ad30d8a5da6b168":0.65,
"0x48185887c8dc95de60ee89722f1d0ee7894cbf0b":0.95,
"0x487fafa2281596ccb154aa6a9e01f9ff43ae1cfe":0.39,
"0x49161f6833d0be67e00b0ed06477536134f4f56f":1.0,
"0x493e18b71fe2ec6d480f488e774803536323d38b":1.0,
"0x4993dcb1061d190b8f5f7ce34ce352c85873553f":1.0,
"0x49b2f43fd1dbff994bc597a806c57b68eb034aee":0.93,
"0x4b72b21f7e9999d568d9b93f0be110257d9938d5":0.99,
"0x4d91ed30d51b755e6eac5f302b407fa2f1c016ab":0.94,
"0x4e59cee7a51cb9d1be92dffb5119f9af508ae56a":0.8,
"0x4f83b3935e5507f56199dc7a661aafeef9583c80":0.8,
"0x5074d2ca173a1434dfc4362fb3bb28a72e35977b":0.86,
"0x53da71014b8c0013758a155c98aa0f512ed57603":0.75,
"0x5415c298dde8c84f4ba726d36b411df6e9a72a6e":0.77,
"0x569020f0b515d13d95eab1818abdc558078f7a58":0.0,
"0x571581ccb605f35f0af032723cbfc5b3f4a41616":0.98,
"0x58918e7975be408b2b7400a83cce9ad872424912":1.0,
"0x5912794596cd3cc2f36605710fc1fcd6e5886f45":0.2,
"0x5a3c2e8e5e4dea3e41dea2916a34327dbd3238d3":1.0,
"0x5ced9ce5d837d7a69c68048583ccbc86af876c81":1.0,
"0x5d4a2dc39da5710c1bf4cba442c0b6dc4c28c078":0.47,
"0x5de39c9483af5d39893175b91548e5735c703ad2":0.61,
"0x5f169b176fe99ddce439e3bb867e1e688005284e":0.21,
"0x6011655c4afb76f36dd1b08a137a1ba73466b31e":1.0,
"0x619dc40631c5f78606d17ed1528d62898096b31c":1.0,
"0x6243d0b16c5030dbddaa5a51d9134337d1c3e014":0.84,
"0x6291edb6079eb78d52814340fdf748a2d279cc47":0.1,
"0x63850ce907044eac77fba13d59f263ade68093f2":0.71,
"0x64ff984a6d295717ad90de4bfe90835974d42747":0.89,
"0x6510c97e4d3c6d7d3bab835e824fbf9d8447ea95":0.72,
"0x6575759174ad221bba9947bc3f18750ec769b198":0.71,
"0x6606cb3a17833bdf2f73fd4725e950decbdd4d70":0.0,
"0x66c1a6fe836ff555ca32848646acedbbe93bfa3f":0.86,
"0x66ca7fee3d820d801c319a7aede56a9d53c08078":0.95,
"0x66cb857b5b20bdbebddd27a88289db3298e43dd2":0.51,
"0x67ba140b058900cd7a24f337aeca1f056df9246c":1.0,
"0x686880eea810fa9141be46a1acec9eee41755198":0.68,
"0x68f46da42317cdb02ed89ca92d7863fa5071213a":0.96,
"0x69f033ce27733d8717d7d168a3eb8a91610a1121":1.0,
"0x6a3c0f293d20332096c2598e40861e3bc393f2d9":0.35,
"0x6aa1642eee0c2c61715adbb0e71d560bab1da420":1.0,
"0x6bc5d4869bc65e55eec9a1e46d69f2edeb6e33d3":0.38,
"0x6cc3b9f4254f674bde5dad319ee796641994f792":0.96,
"0x6cd2a3a01603eb9b0b18d2d17a330f7521508eaa":1.0,
"0x6d6514eab960a4afa0ce9b6d2a60039dabc23781":0.64,
"0x6e3f61c3bfb991c3db9da39de8d7efa70a7032a4":0.16,
"0x6e9b760c0bdf0e1e2d9d0e85c1a257c7423d8b7d":0.22,
"0x6fa70d26939b2075fcafd2db38099b42cf47907e":0.63,
"0x6ff2cb14da8be7eb57541d250a0196c5f295f140":0.72,
"0x70491c7530e4e92a206258230048402ec7023dea":0.3,
"0x7079512da9e8134b0136c5d448492e894c3f58e8":1.0,
"0x711328f8a60a3d9231d96e4c9424ffd9ab89dba4":1.0,
"0x717990979ff84a32d47205a7eede94317aab7d79":1.0,
"0x71b9174f258a4657278d9e8d52b389b8223bb229":0.82,
"0x721e1f66e85a6a6cdbb390e1e77dac4d86a23439":0.97,
"0x72358c6b25404e3e6a6e882305d81d6d7c15a304":1.0,
"0x726e9d517a96053a87d3beafae95a3678539aafb":0.95,
"0x74263916cc15049f270d56b838b8938a9a837b6d":0.77,
"0x74f1b8944c7b10f7239e3dda0de6b8ee42e816a8":0.12,
"0x75a27d0cc95b3586297c1e6b5417269332cd6992":0.18,
"0x765550c1f0af33254a2ac826710d33a4410c1fa8":0.95,
"0x7c0ad6cbcb17e18e54e08273e56ae301db67643a":0.64,
"0x7cb284668aff4a9334c8e5c689d5cdd4623183a4":1.0,
"0x8007ad03470539b924f93d3d263981c39d05a8f4":0.74,
"0x80f9fdf81ed5089cc017d6ebe40bdc0a2ff43ab9":0.37,
"0x8168195505c66cc4c2eff831e343ae936d1390e7":0.96,
"0x819129ecbbebd2bfb718340364c700b2b7978a35":0.64,
"0x81962d4b60e570db68de998ae77a35d07822ab69":0.84,
"0x8255610c2f74ffa2aa49565b58f18c69b7f4b50d":0.6,
"0x830f0e2d7d2fe12e2d9842622ad42807b9d6cda7":1.0,
"0x8409c85744b24cb27b2a6d17723dd40c61fa753d":0.79,
"0x85f6274350398bee2d26930e607489a0e2eb9cc9":0.52,
"0x86a642f6ee9888795c62a43ec9ca175927bc1ac6":0.0,
"0x8823210c7f19a81ab66f2d243930a301ba24b804":0.64,
"0x884738a2e9dd7a3377efbfff9625b5bc6beefc98":0.97,
"0x891809ccbe713b313eb3de55915f0235e75b8824":1.0,
"0x8a3d3d9e4e61c356819de4edc7e43422d3a50b63":0.17,
"0x8b236f5a1b95a06ec4d59a905af0ec8b73e56b2b":0.17,
"0x8c1026f774fe33016fb36d5f18f5e791d3e0d7b3":0.96,
"0x8c4225dd7544f3f03eaa635cd81022b087b87d77":0.48,
"0x8c6e821f0da71e14f9db3156b0d2e2a7b7201ebf":0.54,
"0x8c8b3c58b60f50f12021d16dd1910e2582877a07":0.78,
"0x8cb3ed8b82e59276ceaef9799287f51dbb450114":1.0,
"0x8f19c41c003e4384be61dc53c718d7c1308a474e":0.01,
"0x9186257f5881a068874a329efeabd542085a9220":0.16,
"0x92a7cfd236957a6f5472ac3f81e6468cd5d8eb78":0.8,
"0x92a9a43770290b962b8f8dd4500dd9b0d81a0e78":0.56,
"0x9303b9feec01fc17332b80fee25ff699513b731a":0.74,
"0x93dd5294fbf8c35190c4616ecc63d9cf88e34ed5":1.0,
"0x94c4fe3b18435aa92024c7c1589537fcda3f43ca":0.46,
"0x94d6530c8d66cf9a789c7f2e6a9c4f2cb20cf121":0.6,
"0x95233b2b6d6155d6456f6f8da8bef8726cc856e0":0.62,
"0x9592adb70397e9de67ba9abe6971e3f50fb7a7b8":0.77,
"0x97276d1b22bcc0690b83de2840e871cebaba9157":0.97,
"0x97bcb1873605e3b07e74898e2050974c8bf930cd":0.99,
"0x9a54eb0366896d5d8b429b39d4460d8b97fed2eb":1.0,
"0x9b2fcb79bdb8a6a6174da327e9335f7889c6d8f8":0.58,
"0x9ba43501360dcacaca09caa523401c7447d8f8c2":1.0,
"0x9baebe30d1cefe0ac5be4be85189c9fa33e95d34":0.99,
"0x9bb67077d068c99bbee4bf4f14916082ab754938":0.95,
"0x9c2b63cf315b18da78c2a03f7497f936768e9b9e":0.86,
"0x9c95da0c1ec3394330998296582c2739cfa752db":0.93,
"0x9d16ed06261b77eed05a5e4b484e7a4d835fe42b":0.73,
"0xa116e4a242ba223dcb28f9bc3a9b6e9ce036edec":1.0,
"0xa18166afa109f6013edb74ce02b0798970daece8":1.0,
"0xa1cce6ea8c929c91ee4b9c78a57b11115d7f6171":0.98,
"0xa3f0b63cc320411f24bc44c8f0de2f1e9d775cd7":1.0,
"0xa4131264e0cfa60b1e8d994551d29ee5f9806c4a":0.49,
"0xa430c01b3354c5e7dc9fbacd17dfedd197f2c6f9":1.0,
"0xa43da0aab839cf651a70e0e310462bb53a3b00f4":0.52,
"0xa53ba9d683f68602ccd767512d5c862a43824021":0.22,
"0xa96b8cd6177dc4319c62ebfcea99bfa89a337d92":1.0,
"0xaa36bad84a150757e7c281e1b0126e58dfb1bd96":0.56,
"0xaa57cd0782fb4583206ce547379e6442db61a128":0.99,
"0xaacb31d68d9f7373559d26dbe688d17dd9fd5aec":0.7,
"0xabb9d267cc87bca23321768cae85ee4779a42b63":1.0,
"0xac37d96bf195f6fcf809a31690a5d44c478daa2a":1.0,
"0xaee6548bb618c28efadf06ee0061eec691479ecc":0.82,
"0xaf3bbbee4f616435dbe0c1bb33e2c6d0f2909035":1.0,
"0xafde461fce5aa0fabdb7711c59db93b65e343e1d":0.69,
"0xb1a0c66711201258aab95891bdd467dea413c18c":0.54,
"0xb35fa198138fc48ddc315ecdc15cb132d31a9f0f":0.99,
"0xb374ff4a646d3449231a8a57fc7cb6c85ae61308":0.99,
"0xb37aa8834f9baefc6fb3312f59df8ddf0348f1b1":0.64,
"0xb3cf4ccddf8e918283bbf1b0e276bfc61a78e7f3":0.16,
"0xb474a4da8c5726c95e7de43f15c49f39ccaaa4bc":0.51,
"0xb72ce854b295e132ba3135aecd7aea64e0aa4f96":0.3,
"0xb8160e163095a36c657deb0a436ccc9e67f39e90":0.74,
"0xb89bfe9b9813607adf83489e0dca6ab25c4d1a22":0.99,
"0xb8da71bdd9d660c45a0c007ca7b6669456de0092":0.97,
"0xb8e69b66c2a4d26db7b602d8f170dfb46b8f9767":0.63,
"0xb9012e0d9b60d3920286309328b935cdfa609fc4":1.0,
"0xbadaf319415c17f28824a43ae0cd912b9d84d874":1.0,
"0xbb77b72c74d850bd1d10055e9607326ea190232a":0.9,
"0xbbf379252411511adab081f016dc991aa6bbaa3a":1.0,
"0xbdad67aca6283e77c982e2eff2e1c8a5bbd83ef7":1.0,
"0xbe78735039230635d5debcdc11400619d7e2c533":0.82,
"0xc0f89d4e30b3ab40ab1f1979ebdcf8a02c39ae2e":0.68,
"0xc1d971eadb83e32358b828cef7a6f722770c5333":1.0,
"0xc2494b32d65dea3a3a80712589d10bc5733f8a61":0.0,
"0xc2f2d01b227948e59f25aeb3d49564b8975d0ff7":0.0,
"0xc31fdeab99cc3a1ff67f42cf5dbdde35dce0f04a":0.59,
"0xc49fe658479db29e1a2fefebf0735f657dca9e05":0.11,
"0xc4ba51d42463746b6cf4231cd2c9484afa7268fa":0.07,
"0xc5dbdeb9d7b057e9bcc0fa874940ea5cd529b42d":1.0,
"0xc6beb58b302adbc88a64b34e8f991c283dffa0f3":0.63,
"0xc6f1e1e8ae814ff217745da5de7a0fbac6095729":1.0,
"0xc8b9a30184244d427169cf62485dde6041b2b836":0.49,
"0xc96aeabae8c81faf8d803201da1d2461cefc396a":0.66,
"0xcb239d37d4e32efe494c1701f3d8a50b72078189":0.95,
"0xcb59c3db857bae4b9dd41385b152c5d607aee21d":1.0,
"0xcd30f4698c6f5f3829893e68e183a8e5ea18f316":0.52,
"0xcd6d8ff026e08b7fe0faf47d877e18d2af9375c2":0.96,
"0xcd91a549956854fdc38efad7e80ff5da8f5432b8":0.64,
"0xce9bbd843e6ed420eb93756062bcffff41657f15":0.65,
"0xcfce2a14ab7a79a76ce11ce035e8b0c8804280c7":0.53,
"0xd064251efc30a38c3323e42113656144d4b8c4d1":0.86,
"0xd1156233fca80629cbf6ce80d86a019e04e74906":0.81,
"0xd123211134d5dffbaaad1effd054f4b8a686d341":0.81,
"0xd1a63a243042d864520512fbdbd2fd20e0ab1507":0.59,
"0xd20b71c94cf1329b7042fa4d976b60663c463a20":0.7,
"0xd226cdb339ab6dab0e8f84d7531ecee0ea5335ac":0.54,
"0xd34881fce61c3ef3ece1745f238818eedea20265":0.84,
"0xd37d84a14d70ac7300defe9997074b3b3fd7c735":0.45,
"0xd6d0c14970be25f18de83e99290f0a60e0accc0a":0.66,
"0xd86d87914387111b47355e87aca7c032dbe5648d":0.39,
"0xd8867be278a60dd41589f114d8d8f4e509825b12":1.0,
"0xda3407bec4c1f26d40afceb442de75b8260b01a8":0.63,
"0xdacf9f8d0341fa3770fae5c7ccd9dcfed23e3c74":0.89,
"0xdc8f4237ded78506b43cb895f887897ef606d0e4":0.02,
"0xdd22fb0e71982d6793e9a22e47306c462eba2013":0.58,
"0xddbcb1c15e19f2f11aa79e5f58395bffcb2e28c3":1.0,
"0xddc38b82423310f5bbf2e2dc58745661a624029c":0.45,
"0xde9e40b8509846eb467cfa911b87417c3e4748cd":0.22,
"0xdff694429305cb0aec3909659dbf6c2d461e1963":0.89,
"0xe0d1f36bfe8c73ccb24007346c790fe726fc82b1":1.0,
"0xe16f112b529ff5ee751276998b2242d760aca33f":0.78,
"0xe1b361d6a6f237b9ed7534d19b232df8369e1426":0.51,
"0xe27cd4696c9fa32d69aa578aca4ef8b7397179e0":1.0,
"0xe3e47233c71ccebab5885d1953d0beade45b8087":0.69,
"0xe6307b98bceee038834a68358e17804999c6ef20":1.0,
"0xe7590338d435112c032e3ea51ff3d08a27a1e7ca":0.03,
"0xe8ca3f758c93f44f3ec210542ab78afb7c0bcccb":0.86,
"0xe8d78397160e13edc306a63b1d88c9c1f3dd1252":0.94,
"0xe8db439839ab5fd42163ed7951c5adc637457c68":0.48,
"0xe904443b4084bbda216e344353a44cd4324a2d9f":0.81,
"0xeb22f4735df6bd5d14e1b5fd10faefa7757d808a":0.56,
"0xebca448aa8de10836e0b70b29fbd6de7ce3dda8b":0.85,
"0xece515a4fa539b2f284bcf79b440bbb6f2ec6de0":0.72,
"0xed442937de6f14d7fc67d0b81dd48446edfb0cf6":1.0,
"0xef9fb7322631ecb96f40c7210006ccb4066d8924":0.74,
"0xefb70577dc01cee93601053a2d18d419827a0870":0.82,
"0xf0acc505d85f9c520fef51017bb5f0a4f63780c0":0.86,
"0xf1866d67c8c6f0ad9f6c3345fae8d2aac8ad03a9":0.9,
"0xf23c568e05d3ba439fbeeb61358731bebc120a16":0.95,
"0xf3618ba9f63638ab77e85553c67dbb9aaeba783a":0.96,
"0xf395a47ed88c8f18df328680ef0fbbf496e523dd":0.82,
"0xf4520e9efaf97efde6108a90cee1a25cfc5a4d43":1.0,
"0xf5c1e68e5249c10505e5418d8001e919b6040101":0.51,
"0xf5c7c41eb39527c3b10fc32d7976ba0541185cec":1.0,
"0xf5fe759cece500f58a431ef8dacea321f6e3e23d":0.49,
"0xf693d8b14aaf959990a04cc880cfaa7778fab473":1.0,
"0xf697aed96e72954e1588f91fa8352e1116ebc72c":1.0,
"0xf89766ba82d3efb32192e11ab5e3326de81a7f01":1.0,
"0xf95b7145734ec1929104538c0c5c591d6d194b96":0.33,
"0xf9db42cd8186e1547c85bb80f2616af109c88dc1":0.91,
"0xf9dfba7b1cb201986085f755d7327ed9f7d6210e":1.0,
"0xfb038b47ffa7d44836836c7923270bddd5671a23":0.89,
"0xfb48c8e007a8e45700b39191bad0904c80cd6ad1":0.09,
"0xfb9d744a5cc604dc5211d76614e135b178476577":0.73}""")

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


UPDOWN = re.compile(r"updown-|up-or-down")
SUB_EVENT = re.compile(r"-(more-markets|halftime-result|first-half|exact-score).*")


def event_key(slug: str) -> str:
    """One match is one observation, however many markets he has bet on in it."""
    return SUB_EVENT.sub("", slug or "")


def short(w: str) -> str:
    return w[2:10]


def cost_of(q: float, fee: float, builder: float = 0.0) -> float:
    """Price of one share with the taker fee and the builder fee."""
    return q * (1 + fee * (1 - q) + builder)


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


# ----------------------------------------------------------------------------------------------- history of a wallet
class Markets:
    """Local cache: decided markets never change, open ones are read again after a day."""

    def __init__(self, path: str):
        self.db = sqlite3.connect(path, timeout=30)
        self.db.execute("create table if not exists m(c text primary key, closed int, ct real, gs real, k0 text, o0 real, o1 real, fr real, ts real)")
        self.db.execute("create table if not exists w(w text primary key, ts real, ok int, info text)")
        self.db.commit()

    def get(self, conds: list[str]) -> dict:
        out, now = {}, time.time()
        for i in range(0, len(conds), 500):
            ch = conds[i:i + 500]
            for r in self.db.execute(f"select * from m where c in ({','.join('?' * len(ch))})", ch):
                if r[1] or now - r[8] < DAY:
                    out[r[0]] = r[1:8]
        return out

    def put(self, items: list[tuple]):
        self.db.executemany("insert or replace into m values(?,?,?,?,?,?,?,?,?)", items)
        self.db.commit()

    def checked(self, w: str):
        r = self.db.execute("select ts, ok from w where w=?", (w,)).fetchone()
        return r or (0.0, 0)

    def set_checked(self, w: str, ok: bool, info: dict):
        self.db.execute("insert or replace into w values(?,?,?,?)", (w, time.time(), int(ok), json.dumps(info)))
        self.db.commit()


def gamma_row(m: dict):
    """(cond, closed, close time, start, token 0, price 0, price 1, fee, now) of a gamma market, or None."""
    try:
        k, o = json.loads(m.get("clobTokenIds") or "[]"), [float(x) for x in json.loads(m.get("outcomePrices") or "[]")]
    except (TypeError, ValueError):
        return None
    if len(k) != 2 or len(o) != 2:
        return None
    final = bool(m.get("closed")) and all(x in (0.0, 0.5, 1.0) for x in o)
    fr = f((m.get("feeSchedule") or {}).get("rate")) if m.get("feesEnabled") else 0.0
    return (m["conditionId"], int(final), parse_time(m.get("closedTime")), parse_time(m.get("gameStartTime")), str(k[0]), o[0], o[1], fr, time.time())


def score_history(buys: list[dict], mk: dict, now: float) -> dict:
    """The history level, exactly as in the replay. buys = [{cond, token, price, size, ts, slug}] in time order."""
    first, sides, usd = {}, defaultdict(set), defaultdict(float)
    for b in buys:
        if UPDOWN.search(b["slug"]):
            continue
        c = b["cond"]
        sides[c].add(b["token"])
        usd[c, b["token"]] += b["price"] * b["size"]
        if c not in first and usd[c, b["token"]] >= MIN_TRADER_USD:
            first[c] = (b, len(sides[c]) > 1)
    n = len(first)
    out = {"markets": n, "both": round(sum(len(sides[c]) > 1 for c in first) / n, 3) if n else 0.0, "events": 0, "z": 0.0, "fast": 0.0,
           "last": round((now - max((b["ts"] for b in buys), default=0)) / DAY, 1)}
    ev, old, fast = defaultdict(list), 0, 0
    for c, (b, second) in first.items():
        q = b["price"] + HIST_SLIP
        m = mk.get(c)
        if second or m is None or not 0.05 <= b["price"] <= 0.90 or q > 0.95:
            continue
        closed, ct, gs, k0, o0, o1, fr = m
        if gs and b["ts"] >= gs or b["ts"] < now - HISTORY_WINDOW_DAYS * DAY:
            continue                                        # bets on running games are not copied, so they do not count
        ct = max(ct or b["ts"], b["ts"] + 60) if closed else math.inf
        if b["ts"] < now - 3 * DAY:
            old += 1
            fast += ct - b["ts"] <= 3 * DAY
        if ct < now - 3600:
            ev[event_key(b["slug"])].append((o0 if b["token"] == k0 else o1) - cost_of(q, fr))
    v = [sum(x) / len(x) for x in ev.values()]
    out["events"], out["fast"] = len(v), round(fast / old, 3) if old else 0.0
    if len(v) > 1:
        mu = sum(v) / len(v)
        sd = math.sqrt(sum((x - mu) ** 2 for x in v) / (len(v) - 1))
        out["z"] = round(mu / (sd / math.sqrt(len(v))), 2) if sd > 0 else 0.0
        out["edge"] = round(mu, 4)
    return out


def history_ok(h: dict) -> bool:
    return h["markets"] >= MIN_MARKETS and h["both"] < MAX_BOTH_SHARE and h["events"] >= MIN_EVENTS and h["z"] >= HIST_Z \
        and h["fast"] >= MIN_FAST_SHARE and h["last"] <= ACTIVE_DAYS


def taker_ok(h: dict) -> bool:
    return MIN_TAKER_SHARE <= 0 or (h.get("taker") is not None and h["taker"] >= MIN_TAKER_SHARE)


def taker_share(buys: list[dict], market: set[tuple]) -> float | None:
    """Share of market buys among his last 100 entries (the purchase that brings a market to MIN_TRADER_USD)."""
    seen, usd, v = set(), defaultdict(float), []
    for b in buys:
        if UPDOWN.search(b["slug"]) or b["cond"] in seen:
            continue
        usd[b["cond"], b["token"]] += b["price"] * b["size"]
        if usd[b["cond"], b["token"]] >= MIN_TRADER_USD:
            seen.add(b["cond"])
            if MIN_PRICE <= b["price"] <= MAX_PRICE:
                v.append((b["tx"], b["token"]) in market)
    v = v[-100:]
    return round(sum(v) / len(v), 2) if v else None


# -------------------------------------------------------------------------------------------------- one trader's file
def new_trader(source: str, hist: dict | None = None, base=None, last=None) -> dict:
    """base = [events, sum, sum of squares] of the copies counted before; ev = the events copied by this bot."""
    return {"src": source, "hist": hist or {}, "hist_ok": bool(hist), "checked": 0.0, "base": base or [0, 0.0, 0.0], "last": last or [],
            "ev": {}, "on": False, "signals": 0, "filled": 0, "added": int(time.time())}


def form(t: dict) -> dict:
    """events, average result per share, z and the last-N average of the copies of a trader at our price."""
    v = [s / n for s, n in t["ev"].values()]
    n, s, sq = t["base"][0] + len(v), t["base"][1] + sum(v), t["base"][2] + sum(x * x for x in v)
    out = {"n": n, "mean": s / n if n else 0.0, "z": 0.0, "recent": None}
    if n > 1:
        sd = math.sqrt(max(0.0, (sq - s * s / n) / (n - 1)))
        out["z"] = out["mean"] / (max(sd, 0.15) / math.sqrt(n))     # 0.15: a few equal results are no proof
    if DROP_LAST > 0 and n >= 5:
        r = (t["last"] + v)[-DROP_LAST:]
        out["recent"] = sum(r) / len(r)
    return out


def next_on(on: bool, x: dict) -> bool:
    """Battle or not after the latest results."""
    bad = x["recent"] is not None and x["recent"] < 0
    if on and (x["z"] < DROP_Z or bad):
        on = False
    if not on and x["n"] >= SANDBOX_EVENTS and x["z"] >= SANDBOX_Z and not bad:
        on = True
    return on


def advance_ok(hist_z: float, x: dict) -> bool:
    """A strong history, and nothing in the copies speaks against it yet."""
    return ADVANCE_Z > 0 and hist_z >= ADVANCE_Z and (x["n"] < SANDBOX_EVENTS or x["z"] > 0) and not (x["recent"] is not None and x["recent"] < 0)


def stake_pct(mode: str, x: dict, level: str = "battle") -> float:
    if level == "advance":
        return ADVANCE_PCT
    if mode != "tiers":
        return STAKE_PCT
    got = [p for z, n, p in TIERS if x["z"] >= z and x["n"] >= n]
    return max(got) if got else TIERS[0][2]


# ------------------------------------------------------------------------------------------------------------ state
@dataclass
class Entry:
    """What one trader has done in one token."""
    bought: float = 0.0           # money he has put in so far (sales do not reduce it: one signal per market)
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
        self.mk = Markets(DB_FILE)
        self.group_set: set[str] = set()                       # sandbox + battle: the wallets that are watched
        self.group_ver = 0
        self.tokens: dict[str, Token] = {}
        self.cond_sides: dict[tuple, set] = defaultdict(set)   # (condition, wallet) -> tokens bought
        self.fired: set[tuple] = set()                         # (condition, wallet) that have had their signal
        self.seen: set[str] = set()
        self.chain_tx: set[tuple[str, str, str]] = set()
        self.api_tx: set[tuple[str, str, str]] = set()         # the same for trades first seen by RTDS / polling
        self.meta: dict[str, dict] = {}
        self.st = {"realized": 0.0, "peak": 0.0, "open": {}, "closed": [], "conditions": [], "pending": {}, "redeem": {}, "day": "",
                   "day_usd": 0.0, "signals": 0, "missed": 0, "traders": {}, "copies": {}, "insiders": {}, "ins_stat": {}, "seeded": False}
        self.busy: set[str] = set()
        self.reserved: dict[str, tuple] = {}                   # token -> (usd, wallet, event) of orders on their way
        self.lags: dict[str, deque] = defaultdict(lambda: deque(maxlen=200))
        self.client = None
        self.stats = defaultdict(int)
        self.stop = asyncio.Event()
        self.dirty = False
        self.queue: OrderedDict[str, str] = OrderedDict()      # wallets waiting for the history check -> source
        self.seen_wallets: OrderedDict[str, set] = OrderedDict()   # intake: wallet -> markets seen
        self.big: OrderedDict[tuple, float] = OrderedDict()    # insiders: (wallet, condition) -> money at a low price
        self.ins_busy: set[str] = set()

    # ---- persistence
    def load(self):
        if os.path.exists(STATE_FILE):
            self.st.update(json.load(open(STATE_FILE)))
            self.st.pop("books", None)                     # version 1.0
        elif MODE == "live" and os.path.exists(PAPER_STATE):   # first live start: everything the sandbox has learned on paper, no money figures
            p = json.load(open(PAPER_STATE))
            for k in ("traders", "copies", "insiders", "ins_stat", "seeded"):
                self.st[k] = p[k]
            jlog("sandbox_taken_from_paper", traders=len(p["traders"]), copies=len(p["copies"]))
        if not self.st["seeded"]:
            for w, (ev, z, fast, n, s, sq, last) in SEED.items():
                t = new_trader("seed", {"events": ev, "z": z, "fast": fast} if ev else None, [n, s, sq], last)
                t["checked"] = time.time() - random.random() * RECHECK_DAYS * DAY if ev else 0.0
                self.st["traders"].setdefault(w, t)
            self.st["seeded"] = True
        for w in BAN:
            self.st["traders"].pop(w, None)
        for w in EXTRA:
            if w not in self.st["traders"] and w not in BAN:
                self.queue[w] = "env"
        self.taker_level()
        for w in self.st["traders"]:
            self.judge(w, quiet=True)
        self.regroup()

    def taker_level(self):
        """At the start: traders who wait with limit orders leave at once; unknown ones and those let in by a new limit are checked first."""
        if MIN_TAKER_SHARE <= 0:
            return
        out = []
        for w, t in self.st["traders"].items():
            h = t["hist"]
            if "taker" not in h and w in SEED_TAKER:
                h["taker"] = SEED_TAKER[w]
            if t["hist_ok"] and "taker" not in h:
                t["checked"] = 0.0
            elif t["hist_ok"] and not taker_ok(h):
                t["hist_ok"], t["maker_out"] = False, True
                out.append(short(w))
            elif t.get("maker_out") and taker_ok(h):
                t["checked"], t["maker_out"] = 0.0, False
        if out:
            self.dirty = True
            jlog("limit_order_traders_out", n=len(out), wallets=",".join(out))

    def save(self):
        self.dirty = False
        tmp = STATE_FILE + ".tmp"
        with open(tmp, "w") as fh:
            json.dump(self.st, fh, separators=(",", ":"))
        os.replace(tmp, STATE_FILE)

    async def save_loop(self):
        while not self.stop.is_set():
            await self.sleep(15)
            if self.dirty:
                self.save()

    # ---- levels
    def level(self, w: str) -> str:
        t = self.st["traders"].get(w)
        if t is None:
            return "unknown"
        if not t["hist_ok"]:
            return "reserve"
        if not self.copyable(t) or MIN_TAKER_SHARE > 0 and "taker" not in t["hist"]:
            return "sandbox"                                # no money before it is known how he buys
        return "battle" if t["on"] else "advance" if advance_ok(t["hist"].get("z", 0.0), form(t)) else "sandbox"

    def money(self, w: str) -> bool:
        return self.level(w) in ("battle", "advance")

    @staticmethod
    def copyable(t: dict) -> bool:
        return MIN_COPY_SHARE <= 0 or t["signals"] < 10 or t["filled"] / t["signals"] >= MIN_COPY_SHARE

    def judge(self, w: str, quiet: bool = False):
        """Moves a trader between sandbox and battle after a new result."""
        t = self.st["traders"][w]
        x, was, before = form(t), t["on"], t.get("lvl")
        t["on"] = next_on(was, x)
        if t["on"] != was:
            self.dirty = True
            if not quiet:
                jlog("promoted" if t["on"] else "dropped", trader=short(w), wallet=w, level=self.level(w), events=x["n"], z=round(x["z"], 2),
                     per_share=round(x["mean"], 3), recent=round(x["recent"], 3) if x["recent"] is not None else None)

        t["lvl"] = self.level(w)
        if not quiet and before != t["lvl"] and t["on"] == was and "advance" in (before, t["lvl"]):
            jlog("advance_on" if t["lvl"] == "advance" else "advance_off", trader=short(w), wallet=w, level=t["lvl"], history_z=t["hist"].get("z"),
                 events=x["n"], z=round(x["z"], 2))

    def regroup(self):
        g = {w for w, t in self.st["traders"].items() if t["hist_ok"]}
        if len(g) > MAX_SANDBOX:                            # battle first, then by the history
            g = set(sorted(g, key=lambda w: (not self.st["traders"][w]["on"], not self.money(w), -self.st["traders"][w]["hist"].get("z", 0)))[:MAX_SANDBOX])
        if g != self.group_set:
            self.group_set = g
            self.group_ver += 1

    # ---- sizing
    def deposit(self) -> float:
        """Current capital of this bot: START_DEPOSIT plus everything it has won or lost."""
        return START_DEPOSIT + self.st["realized"]

    def halted(self) -> bool:
        """Live only: on paper the statistics must go on whatever the result."""
        top = START_DEPOSIT + self.st["peak"]
        return MODE == "live" and MAX_DRAWDOWN_PCT > 0 and top - self.deposit() >= top * MAX_DRAWDOWN_PCT / 100.0

    @staticmethod
    def size(cap: float, pct: float, total: float, trader: float, event: float, today: float) -> float:
        """Stake within all limits; 0 = no room."""
        want = min(MAX_ORDER_USD, max(MIN_ORDER_USD, cap * pct / 100.0))
        room = min(cap * MAX_TOTAL_PCT / 100.0 - total, cap * MAX_TRADER_PCT / 100.0 - trader, cap * MAX_EVENT_PCT / 100.0 - event, cap - total,
                   cap * MAX_TRADER_DAY_PCT / 100.0 - today if MAX_TRADER_DAY_PCT > 0 else cap)
        s = usd_down(min(want, room))
        return s if s >= min(MIN_ORDER_USD, want) - 1e-9 else 0.0

    def exposure(self, w: str, ev: str) -> tuple[float, float, float]:
        rows_ = [(p["cost"], p["wallet"], event_key(p["slug"])) for p in self.st["open"].values()]
        rows_ += [(p["usd"], p["sig"]["wallet"], event_key(p["slug"])) for k, p in self.st["pending"].items() if k not in self.reserved]
        rows_ += list(self.reserved.values())
        return sum(r[0] for r in rows_), sum(r[0] for r in rows_ if r[1] == w), sum(r[0] for r in rows_ if r[2] == ev)

    def after_trader(self, w: str) -> float:
        """Money put after this trader in the last 24 hours, whatever has become of the bets."""
        since = time.time() - DAY
        s = sum(p["cost"] for p in self.st["open"].values() if p["wallet"] == w and p["opened"] > since)
        for c in reversed(self.st["closed"]):               # in order of closing: a bet closed over a day ago was opened earlier still
            if c["closed"] <= since:
                break
            if c["wallet"] == w and c["opened"] > since:
                s += c["cost"]
        s += sum(p["usd"] for k, p in self.st["pending"].items() if k not in self.reserved and p["sig"]["wallet"] == w)
        return s + sum(u for u, a, _ in self.reserved.values() if a == w)

    def day_reset(self):
        d = time.strftime("%Y-%m-%d", time.gmtime())
        if self.st["day"] != d:
            self.st["day"], self.st["day_usd"] = d, 0.0

    # ---- trades in
    def intake(self, w: str, cond: str, slug: str, side: str, price: float, usd: float, r: dict):
        """Every trade of the stream: new wallets for the history check, big cheap bets for the insider list."""
        if side != "BUY" or w in BAN or UPDOWN.search(slug):
            return
        if w not in self.st["traders"] and w not in self.queue and usd >= MIN_TRADER_USD and MIN_PRICE <= price <= MAX_PRICE:
            s = self.seen_wallets.setdefault(w, set())
            s.add(cond)
            if len(s) >= SEEN_MARKETS:
                self.seen_wallets.pop(w, None)
                ts, _ = self.mk.checked(w)
                if time.time() - ts > RESCREEN_DAYS * DAY and len(self.queue) < 20000:
                    self.queue[w] = "stream"
            while len(self.seen_wallets) > 200_000:
                self.seen_wallets.popitem(last=False)
        if INSIDER_MIN_USD > 0 and price <= INSIDER_MAX_PRICE:
            known = self.st["insiders"].get(w)
            k = (w, cond)
            self.big[k] = self.big.get(k, 0.0) + usd
            need = INSIDER_AGAIN_USD if known else INSIDER_MIN_USD
            if self.big[k] >= need and w not in self.ins_busy and not (known and cond in known["bets"]):
                self.ins_busy.add(w)
                self.loop_task(self.insider(w, cond, slug, price, self.big[k], r))
            while len(self.big) > 100_000:
                self.big.popitem(last=False)

    def on_trade(self, r: dict, source: str, old: bool = False):
        """old = read from his history: known, never copied."""
        w = str(r.get("proxy_wallet") or r.get("proxyWallet") or "").lower()
        slug = r.get("event_slug") or r.get("eventSlug") or r.get("slug") or ""
        token = str(r.get("token_id") or r.get("asset") or "")
        side = str(r.get("side") or "").upper()
        size, price = f(r.get("size")), f(r.get("price"))
        cond = str(r.get("condition_id") or r.get("conditionId") or "")
        if not w or not token or side not in ("BUY", "SELL") or size <= 0 or not (0 < price < 1):
            return
        if source == "rtds":
            self.intake(w, cond, slug, side, price, size * price, r)
        if w not in self.group_set and not old:
            return
        ts = f(r.get("timestamp"))
        if ts > 1e11:
            ts /= 1000.0
        tx = str(r.get("transaction_hash") or r.get("transactionHash") or "")
        if source != "chain" and (tx.lower(), w, token) in self.chain_tx:
            return                                          # already counted from the chain (amounts aggregated)
        key = f"{tx}|{token}|{side}|{size:.4f}|{w}" if tx else f"{w}|{token}|{side}|{size:.4f}|{price:.4f}|{int(ts)}"
        if key in self.seen:
            return
        self.seen.add(key)
        if source != "chain" and tx:
            self.api_tx.add((tx.lower(), w, token))
        self.stats[f"trades_{source}"] += 1
        if not old:
            self.lags[source].append(max(0.0, time.time() - ts))
        if side != "BUY":
            return                                          # held to the end: his sales do not matter
        t = self.tokens.get(token)
        if t is None:
            t = self.tokens[token] = Token(cond, slug, str(r.get("title") or ""), str(r.get("outcome") or ""))
        if not t.condition and cond:
            t.condition = cond
        e = t.traders.setdefault(w, Entry())
        e.last_ts = max(e.last_ts, ts)
        e.bought += size * price
        self.cond_sides[(t.condition, w)].add(token)
        if e.bought >= MIN_TRADER_USD and (t.condition, w) not in self.fired:
            self.fired.add((t.condition, w))
            if not old:
                self.check(token, t, w, ts, price)

    def check(self, token: str, t: Token, w: str, ts: float, price: float):
        """Trader w has just reached MIN_TRADER_USD in this market for the first time."""
        age = time.time() - ts
        lvl = self.level(w)
        sig = dict(token=token, slug=t.slug, title=t.title, outcome=t.outcome, trader=short(w), wallet=w, level=lvl,
                   trigger_price=round(price, 4), age_s=round(age, 1), his_usd=round(t.traders[w].bought, 2))
        why = None
        if age > MAX_SIGNAL_AGE_S:
            why = "stale"
        elif not t.condition:
            why = "market unknown"
        elif SKIP_UPDOWN and UPDOWN.search(t.slug):
            why = "up/down market"
        elif len(self.cond_sides[(t.condition, w)]) > 1:
            why = "he holds both sides"
        elif not MIN_PRICE <= price <= MAX_PRICE:
            why = "price outside MIN_PRICE..MAX_PRICE"
        if why:
            self.stats["skip_" + why.split()[0]] += 1
            if lvl in ("battle", "advance"):
                jlog("skip", reason=why, **sig)
            return
        self.loop_task(self.start_entry(token, t, w, price, sig))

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

    async def start_entry(self, token: str, t: Token, w: str, price: float, sig: dict):
        try:
            info = await self.market_info(t.condition)
            now, why = time.time(), None
            if info is None:
                why = "market data unavailable"
            elif info["closed"]:
                why = "market closed"
            elif SKIP_STARTED and info["start"] and now >= info["start"]:
                why = "game already started"
            elif MAX_DAYS_TO_END > 0:
                end = parse_time(info["end"])
                if end is None or end - now > MAX_DAYS_TO_END * DAY:
                    why = "ends too late"
            if why:
                self.stats["skip_" + why.split()[0]] += 1
                if sig["level"] in ("battle", "advance"):
                    jlog("skip", reason=why, **sig)
                return
        except Exception as e:  # noqa: BLE001
            jlog("signal_error", err=f"{type(e).__name__}: {e}"[:300], **sig)
            return
        sig["fee_rate"], sig["start"], sig["end"] = info["fee"], int(info["start"]) if info["start"] else None, info["end"]
        jobs = [self.sandbox_copy(token, t, w, price, sig)]
        if sig["level"] in ("battle", "advance"):
            self.st["signals"] += 1
            jlog("signal", **sig)
            c = t.condition
            if MAX_BATTLE_PRICE > 0 and price > MAX_BATTLE_PRICE + 1e-9:
                self.stats["skip_expensive"] += 1
                jlog("skip", reason="above MAX_BATTLE_PRICE", **sig)
            elif c in self.st["conditions"] or c in self.busy:
                self.stats["skip_already"] += 1
                jlog("skip", reason="market already traded", **sig)
            else:
                self.busy.add(c)
                jobs.append(self.execute(token, t, price, sig))
        await asyncio.gather(*jobs)

    # ---- sandbox: every bet of every watched trader, on paper, at our price
    async def buy_on_paper(self, token: str, usd: float, limit: float, start) -> tuple[float, float, float | None]:
        """(spent, shares, best ask) from the real order book within the limit, waiting up to EXEC_RETRY_S for the price."""
        await asyncio.sleep(PAPER_DELAY_S)
        deadline, best = time.time() + EXEC_RETRY_S, None
        while True:
            if SKIP_STARTED and start and time.time() >= start:
                break
            asks, tick = await self.book(token)
            best = asks[0][0] if asks else None
            spent, sh = self.paper_fill(asks, usd, px_down(limit, tick) + 1e-9)
            if spent >= usd * 0.5:
                return spent, sh, best
            if time.time() >= deadline:
                break
            await asyncio.sleep(min(4.0, max(0.2, deadline - time.time())))
        return 0.0, 0.0, best

    async def sandbox_copy(self, token: str, t: Token, w: str, price: float, sig: dict):
        tr = self.st["traders"].get(w)
        if tr is None:
            return
        try:
            spent, sh, best = await self.buy_on_paper(token, SANDBOX_USD, min(price + MAX_SLIPPAGE, MAX_PAY), sig["start"])
        except Exception as e:  # noqa: BLE001
            jlog("sandbox_error", err=f"{type(e).__name__}: {e}"[:200], token=token)
            return
        tr["signals"] += 1
        self.dirty = True
        if sh <= 0:
            jlog("copy_missed", trader=sig["trader"], level=sig["level"], his_price=round(price, 4), ask=best, slug=t.slug)
            return
        tr["filled"] += 1
        q = spent / sh
        self.st["copies"][f"{w}|{token}"] = dict(w=w, token=token, cond=t.condition, ev=event_key(t.slug), q=round(q, 4), fee=sig["fee_rate"],
                                                 p=round(price, 4), ts=int(time.time()))
        jlog("copy", trader=sig["trader"], level=sig["level"], his_price=round(price, 4), price=round(q, 4), slip=round(q - price, 4),
             slug=t.slug, outcome=t.outcome, age_s=sig["age_s"])

    def settle_copy(self, k: str, c: dict, pay: float):
        self.st["copies"].pop(k, None)
        res = pay - cost_of(c["q"], c["fee"], BUILDER_FEE)
        self.dirty = True
        if c.get("ins"):
            s = self.st["ins_stat"].setdefault(c["ins"], [0, 0, 0.0])
            s[0] += 1
            s[1] += pay > 0.5
            s[2] = round(s[2] + pay / cost_of(c["q"], c["fee"], BUILDER_FEE) - 1, 4)
            jlog("insider_result", wallet=c["w"], kind=c["ins"], price=c["q"], pay=pay, slug=c["ev"])
            return
        t = self.st["traders"].get(c["w"])
        if t is None:
            return
        e = t["ev"].pop(c["ev"], [0.0, 0])                  # moved to the end: the latest event is the latest result
        t["ev"][c["ev"]] = [round(e[0] + res, 4), e[1] + 1]
        x = form(t)
        jlog("copy_result", trader=short(c["w"]), slug=c["ev"], price=c["q"], pay=pay, events=x["n"], z=round(x["z"], 2), level=self.level(c["w"]))
        self.judge(c["w"])

    # ---- insiders
    async def insider(self, w: str, cond: str, slug: str, price: float, usd: float, r: dict):
        """A big cheap bet: is it a young wallet, or a known one that is alive again?"""
        try:
            known = self.st["insiders"].get(w)
            if known is None:
                got, conds = {"user": w, "limit": "500", "taker_only": "false", "side": "BUY", "start": str(int(time.time() - 3 * 365 * DAY))}, set()
                body = await self.api.get(f"{DATA_API}/v2/trades", got)
                if body is None:
                    return
                conds = {str(x.get("condition_id")) for x in rows(body)} | {cond}
                if len(conds) > INSIDER_MAX_MARKETS or ((body.get("pagination") or {}).get("has_more")):
                    self.stats["insider_old_wallet"] += 1
                    self.big[(w, cond)] = -1e12              # do not ask again
                    return
                kind = "first"
            else:
                wins = sum(b.get("pay") == 1.0 for b in known["bets"].values())
                if not wins:
                    return
                kind = "again"
            info = await self.market_info(cond)
            if info is None or info["closed"] or (info["start"] and time.time() >= info["start"]):
                return
            token = str(r.get("token_id") or r.get("asset") or "")
            d = self.st["insiders"].setdefault(w, {"added": int(time.time()), "bets": {}})
            d["bets"][cond] = {"token": token, "p": round(price, 4), "usd": round(usd), "slug": slug, "title": str(r.get("title") or "")[:120],
                               "outcome": str(r.get("outcome") or ""), "ts": int(time.time())}
            self.dirty = True
            jlog("insider_alive" if kind == "again" else "insider_found", wallet=w, usd=round(usd), price=round(price, 4), slug=slug,
                 title=d["bets"][cond]["title"], outcome=d["bets"][cond]["outcome"])
            spent, sh, _ = await self.buy_on_paper(token, SANDBOX_USD, min(price + MAX_SLIPPAGE, MAX_PAY), info["start"])
            if sh > 0:
                self.st["copies"][f"{w}|{token}"] = dict(w=w, token=token, cond=cond, ev=event_key(slug), q=round(spent / sh, 4), fee=info["fee"],
                                                         p=round(price, 4), ts=int(time.time()), ins=kind)
        except Exception as e:  # noqa: BLE001
            jlog("insider_error", err=f"{type(e).__name__}: {e}"[:200])
        finally:
            self.ins_busy.discard(w)

    # ---- history check
    async def markets_of(self, conds: list[str]) -> dict:
        mk = self.mk.get(conds)
        miss = [c for c in conds if c not in mk]
        for closed in ("true", "false"):
            todo = [c for c in miss if c not in mk]

            async def part(ch):
                body = await self.api.get(f"{GAMMA}/markets", [("condition_ids", c) for c in ch] + [("limit", "100"), ("closed", closed)])
                if body is None:
                    raise ConnectionError("gamma")
                return [x for x in (gamma_row(m) for m in rows(body)) if x]
            got = [r for p in await asyncio.gather(*(part(todo[i:i + 40]) for i in range(0, len(todo), 40))) for r in p]
            self.mk.put(got)
            mk.update({r[0]: r[1:8] for r in got})
        return mk

    async def read_buys(self, w: str, taker_only: bool = False) -> list[dict] | None:
        """His purchases of the window, oldest first; None = could not be read, [] = a machine that trades all the time."""
        start, cur, out = int(time.time() - HISTORY_WINDOW_DAYS * DAY), None, []
        for k in range(16):
            q = {"user": w, "limit": "500", "start": str(start), "taker_only": "true" if taker_only else "false", "side": "BUY"}
            if cur:
                q["cursor"] = cur
            body = await self.api.get(f"{DATA_API}/v2/trades", q)
            if body is None:
                return None
            out += [{"cond": str(t.get("condition_id")), "token": str(t.get("token_id")), "price": f(t.get("price")), "size": f(t.get("size")),
                     "ts": f(t.get("timestamp")), "slug": t.get("event_slug") or "", "tx": t.get("transaction_hash")} for t in rows(body)]
            if not taker_only and k == 1 and len(out) >= 900 and out[0]["ts"] - out[-1]["ts"] < 1.5 * DAY:
                return []
            pag = body.get("pagination") or {}
            cur = pag.get("next_cursor")
            if not pag.get("has_more") or not cur:
                break
        return sorted(out, key=lambda b: b["ts"])

    async def check_history(self, w: str) -> dict | None:
        buys = await self.read_buys(w)
        if buys is None:
            return None
        cnt = {b["cond"] for b in buys if not UPDOWN.search(b["slug"])}
        mk = await self.markets_of(sorted(cnt)) if len(cnt) >= MIN_MARKETS else {}
        h = score_history(buys, mk, time.time())
        if MIN_TAKER_SHARE > 0 and history_ok(h):           # asked only when everything else is fine
            m = await self.read_buys(w, taker_only=True)
            if m is None:
                return None
            h["taker"] = taker_share(buys, {(b["tx"], b["token"]) for b in m})
        return h

    async def screen(self, w: str, source: str):
        try:
            h = await self.check_history(w)
        except Exception as e:  # noqa: BLE001
            jlog("screen_error", wallet=w, err=f"{type(e).__name__}: {e}"[:200])
            h = None
        t = self.st["traders"].get(w)
        if h is None:
            self.stats["screen_failed"] += 1
            if t is not None:
                t["checked"] = time.time() - RECHECK_DAYS * DAY + 3600     # once more in an hour
            return
        ok = history_ok(h) and taker_ok(h)
        self.mk.set_checked(w, ok, h)
        self.stats["screened"] += 1
        if t is None and not ok:
            return
        new = t is None
        if new:
            t = self.st["traders"][w] = new_trader(source, h)
        was = t["hist_ok"] and not new
        t["hist"], t["hist_ok"], t["checked"] = h, ok, time.time()
        if ok and not was:
            await self.backfill([w])                        # what he already holds is not copied
            jlog("to_sandbox", trader=short(w), wallet=w, source=source, events=h["events"], z=h["z"], fast=h["fast"], taker=h.get("taker"))
        elif was and not ok:
            jlog("to_reserve", trader=short(w), wallet=w, events=h["events"], z=h["z"], fast=h["fast"], last_days=h["last"], taker=h.get("taker"))
        self.judge(w)
        self.regroup()
        self.dirty = True

    async def screen_loop(self):
        gap = 3600.0 / max(1.0, SCREEN_PER_HOUR)
        while not self.stop.is_set():
            due = [w for w, t in self.st["traders"].items() if time.time() - t["checked"] > RECHECK_DAYS * DAY]
            if due:
                w = min(due, key=lambda a: (not self.st["traders"][a]["on"], self.st["traders"][a]["checked"]))
                await self.screen(w, self.st["traders"][w]["src"])
            elif self.queue:
                w, src = self.queue.popitem(last=False)
                await self.screen(w, src)
            await self.sleep(gap)

    # ---- execution: level 5 only
    async def book(self, token: str):
        b = await self.api.get(f"{CLOB}/book", {"token_id": token}, tries=2, fast=True)
        asks = sorted(((f(a["price"]), f(a["size"])) for a in (b or {}).get("asks", []) if f(a.get("size")) > 0),
                      key=lambda x: x[0])
        return asks, str((b or {}).get("tick_size") or "0.01")

    async def execute(self, token: str, t: Token, trig: float, sig: dict):
        w, ev = sig["wallet"], event_key(t.slug)
        try:
            self.day_reset()
            if self.halted():
                jlog("skip", reason="drawdown limit", token=token, slug=t.slug, realized=self.st["realized"], peak=self.st["peak"])
                return
            x = form(self.st["traders"][w])
            pct = stake_pct(STAKE_MODE, x, sig["level"])
            total, one, same = self.exposure(w, ev)
            today = self.after_trader(w)
            usd = self.size(self.deposit(), pct, total, one, same, today)
            if usd <= 0:
                self.stats["skip_limits"] += 1
                jlog("skip", reason="limits", token=token, slug=t.slug, trader=sig["trader"], in_bets=round(total, 2), of_trader=round(one, 2), of_event=round(same, 2),
                     of_trader_24h=round(today, 2))
                return
            if MAX_DAILY_PCT > 0 and self.st["day_usd"] + usd > max(self.deposit(), START_DEPOSIT) * MAX_DAILY_PCT / 100.0:
                jlog("skip", reason="daily limit", token=token, day_usd=self.st["day_usd"])
                return
            self.reserved[token] = (usd, w, ev)
            sig = {**sig, "pct": pct, "z": round(x["z"], 2)}
            limit = min(trig + MAX_SLIPPAGE, MAX_PAY, MAX_BATTLE_PRICE if MAX_BATTLE_PRICE > 0 else 1.0)
            unknown, best = False, None
            if MODE == "paper":
                filled_usd, filled_sh, best = await self.buy_on_paper(token, usd, limit, sig["start"])
            else:
                deadline = time.time() + EXEC_RETRY_S
                filled_usd = filled_sh = 0.0
                while time.time() < deadline and usd - filled_usd >= 1.0:
                    if SKIP_STARTED and sig.get("start") and time.time() >= sig["start"]:
                        break                               # the game has started while the order was waiting
                    asks, tick = await self.book(token)
                    cap = px_down(limit, tick)
                    best = asks[0][0] if asks else None
                    pause = 2.0
                    if best is not None and best <= cap + 1e-9:
                        got_usd, got_sh, unknown, refused = await self.live_buy(token, usd - filled_usd, cap, t, trig, sig)
                        filled_usd += got_usd
                        filled_sh += got_sh
                        if got_sh > 0:                      # every fill is booked at once: a crash cannot lose it
                            self.open_position(token, t.condition, t.slug, t.title, t.outcome, got_usd, got_sh, trig, sig)
                        if refused or unknown or usd - filled_usd < 1.0:
                            break                           # no money / not allowed, or the answer is unclear: never send blindly
                        pause = 0.3
                    await asyncio.sleep(pause)
            if filled_sh <= 0:
                if not unknown:                             # unknown stays in "pending": pending_loop finds out what happened
                    self.st["missed"] += 1
                    jlog("missed", token=token, trader=sig["trader"], his_price=round(trig, 4), limit=round(limit, 4), ask=best, slug=t.slug)
                return
            if MODE == "paper":
                self.open_position(token, t.condition, t.slug, t.title, t.outcome, filled_usd, filled_sh, trig, sig)
        except Exception as e:  # noqa: BLE001
            jlog("exec_error", token=token, err=f"{type(e).__name__}: {e}"[:300])
        finally:
            self.reserved.pop(token, None)
            self.busy.discard(t.condition)

    def open_position(self, token, condition, slug, title, outcome, usd, shares, trig, sig):
        pos = self.st["open"].get(token)
        if pos:                                             # the rest of a partly filled order found later
            pos["shares"] = round(pos["shares"] + shares, 4)
            pos["spent"] = round(pos["spent"] + usd, 4)
        else:
            pos = {"token": token, "condition": condition, "slug": slug, "title": title, "outcome": outcome, "shares": round(shares, 4),
                   "spent": round(usd, 4), "trigger_price": trig, "trader": sig["trader"], "wallet": sig["wallet"], "level": sig.get("level", "battle"), "pct": sig.get("pct"),
                   "z": sig.get("z"), "fee_rate": sig["fee_rate"], "start": sig.get("start"), "end": sig.get("end"), "opened": int(time.time())}
            self.st["open"][token] = pos
        px = pos["spent"] / pos["shares"]
        pos["avg"] = round(px, 4)
        pos["fee_builder"] = round(BUILDER_FEE * pos["spent"], 4)
        pos["fee"] = round(pos["fee_rate"] * px * (1 - px) * pos["shares"] + pos["fee_builder"], 4)
        pos["cost"] = round(pos["spent"] + pos["fee"], 4)
        if condition not in self.st["conditions"]:
            self.st["conditions"].append(condition)
        self.day_reset()
        self.st["day_usd"] = round(self.st["day_usd"] + usd, 4)
        self.save()
        jlog("entered", slip=round(pos["avg"] - trig, 4), **pos, mode=MODE)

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
        jlog("live_ready", builder=BUILDER_ADDRESS, wallet=getattr(self.client, "wallet", None), wallet_type=str(getattr(self.client, "wallet_type", "")),
             balance=str(bal) if bal is not None else None)

    async def live_buy(self, token: str, usd: float, cap: float, t: Token, trig: float, sig: dict):
        """One FAK buy: (spent USD, shares, unknown, refused).
        The order is written to the state file BEFORE it is sent, so neither a crash nor a lost answer can hide it."""
        amount = usd_down(usd)
        if amount < 1.0:
            return 0.0, 0.0, False, True
        p = {"token": token, "condition": t.condition, "slug": t.slug, "title": t.title, "outcome": t.outcome,
             "trigger_price": trig, "sig": {k: sig.get(k) for k in ("trader", "wallet", "level", "pct", "z", "fee_rate", "start", "end")},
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
            for token, p in list(self.st["pending"].items()):
                if p["condition"] in self.busy:
                    continue                                # the order is being sent right now
                age = time.time() - p["sent"]
                try:
                    usd, shares, final = await self.find_fill(p)
                except Exception as e:  # noqa: BLE001
                    if not p.get("warned"):
                        p["warned"] = True
                        jlog("pending_error", token=token, err=f"{type(e).__name__}: {e}"[:200])
                    continue
                if not final and age < 90:
                    continue                                # give the exchange time to report every fill
                self.st["pending"].pop(token, None)
                if shares > 0:
                    jlog("pending_filled", token=token, slug=p["slug"], usd=round(usd, 4), shares=round(shares, 4), age_s=int(age))
                    self.open_position(token, p["condition"], p["slug"], p["title"], p["outcome"], usd, shares, p["trigger_price"], p["sig"])
                else:
                    self.st["missed"] += 1
                    self.save()
                    jlog("pending_no_fill", token=token, slug=p["slug"], order_id=p["order_id"], age_s=int(age))
            await self.sleep(3)

    # ---- resolution
    def settle(self, token: str, pos: dict, pay: float):
        """The market is decided, a share pays `pay` (1, 0, or 0.5 for a cancelled market)."""
        pnl = round(pos["shares"] * pay - pos["cost"], 4)
        self.st["realized"] = round(self.st["realized"] + pnl, 4)
        self.st["peak"] = max(self.st["peak"], self.st["realized"])
        del self.st["open"][token]
        row = {**{k: pos.get(k) for k in ("token", "slug", "title", "outcome", "trader", "wallet", "level", "trigger_price", "avg", "cost", "pct", "z")},
               "won": pay > 0.5, "pay": pay, "pnl": pnl, "opened": pos["opened"], "closed": int(time.time())}
        self.st["closed"].append(row)
        if MODE == "live" and pay > 0:
            self.st["redeem"][pos["condition"]] = {"slug": pos["slug"], "usd": round(pos["shares"] * pay, 2), "tries": 0, "next": 0}
        self.save()
        jlog("resolved", trader=pos["trader"], slug=pos["slug"], outcome=pos["outcome"], won=row["won"], pnl=pnl, realized=self.st["realized"],
             capital=round(self.deposit(), 2), halted=self.halted())

    async def resolve_loop(self):
        while not self.stop.is_set():
            try:
                await self.resolve_money()
                await self.resolve_copies()
                await self.redeem_all()
            except Exception as e:  # noqa: BLE001
                jlog("resolve_error", err=f"{type(e).__name__}: {e}"[:200])
            await self.sleep(RESOLVE_EVERY_S)

    async def resolve_money(self):
        for token, pos in list(self.st["open"].items()):
            m = await self.api.get(f"{CLOB}/markets/{pos['condition']}")
            toks = (m or {}).get("tokens") or []
            me = next((x for x in toks if str(x.get("token_id")) == token), None)
            if me is None:
                continue
            if not m.get("closed"):
                pos["mark"] = f(me.get("price"), pos["avg"])   # last price, for the value of the open bets
            elif any(x.get("winner") for x in toks):
                self.settle(token, pos, 1.0 if me.get("winner") else 0.0)
            elif len(toks) == 2 and all(abs(f(x.get("price")) - 0.5) < 1e-9 for x in toks):
                self.settle(token, pos, 0.5)                   # cancelled market
            else:
                self.stats["no_winner_yet"] += 1

    async def resolve_copies(self):
        """Hundreds of paper copies: asked 40 markets at a time."""
        need = {c["cond"] for c in self.st["copies"].values()} | \
               {k for d in self.st["insiders"].values() for k, b in d["bets"].items() if "pay" not in b}
        conds = sorted(need)
        for i in range(0, len(conds), 40):
            body = await self.api.get(f"{GAMMA}/markets", [("condition_ids", c) for c in conds[i:i + 40]] + [("limit", "100"), ("closed", "true")])
            got = {r[0]: r for r in (gamma_row(m) for m in rows(body)) if r and r[1]}
            if not got:
                continue
            for k, c in list(self.st["copies"].items()):
                r = got.get(c["cond"])
                if r:
                    self.settle_copy(k, c, r[5] if c["token"] == r[4] else r[6])
            for w, d in self.st["insiders"].items():
                for cond, b in d["bets"].items():
                    r = got.get(cond)
                    if r and "pay" not in b:
                        b["pay"] = r[5] if b["token"] == r[4] else r[6]
                        self.dirty = True
                        jlog("insider_won" if b["pay"] == 1.0 else "insider_lost", wallet=w, usd=b["usd"], price=b["p"], slug=b["slug"])

    async def redeem_all(self):
        """Live: winning shares become money again."""
        if MODE != "live" or not AUTO_REDEEM or self.client is None:
            return
        for c, r in list(self.st["redeem"].items()):
            if time.time() < r["next"]:
                continue
            try:
                h = await asyncio.wait_for(self.client.redeem_positions(condition_id=c), timeout=60)
                await asyncio.wait_for(h.wait(), timeout=180)
                self.st["redeem"].pop(c, None)
                jlog("redeemed", slug=r["slug"], usd=r["usd"])
            except Exception as e:  # noqa: BLE001
                r["tries"] += 1
                r["next"] = time.time() + min(6 * 3600, 600 * r["tries"])
                jlog("redeem_error", slug=r["slug"], usd=r["usd"], tries=r["tries"], err=f"{type(e).__name__}: {e}"[:200],
                     hint="redeem it in the Polymarket app" if r["tries"] >= 3 else "")
                if r["tries"] >= 10:
                    self.st["redeem"].pop(c, None)
            self.save()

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

    def chain_wallets(self) -> list[str]:
        return sorted(w for w in self.group_set if CHAIN_SCOPE != "battle" or self.money(w))

    async def chain_loop(self):
        if not POLYGON_WS_URL or websockets is None:
            jlog("chain_disabled", reason="POLYGON_WS_URL not set" if not POLYGON_WS_URL else "websockets missing")
            return
        backoff = 1.0
        while not self.stop.is_set():
            group = self.chain_wallets()
            if not group:
                await self.sleep(30)
                continue
            jlog("chain_connecting", host=POLYGON_WS_URL.split("//", 1)[-1].split("/", 1)[0])     # the key in the URL path is never logged
            try:
                async with websockets.connect(POLYGON_WS_URL, open_timeout=10, close_timeout=2, max_size=2 ** 24) as ws:
                    parts = [group[i:i + 100] for i in range(0, len(group), 100)]
                    for i, part in enumerate(parts, 1):     # OrderFilled only: OrdersMatched repeats the taker fill and doubles the Alchemy cost
                        flt = {"address": EXCHANGES, "topics": [[T_FILLED], None, ["0x" + "0" * 24 + a[2:] for a in part]]}
                        await ws.send(json.dumps({"jsonrpc": "2.0", "id": i, "method": "eth_subscribe", "params": ["logs", flt]}))
                    self.stats["chain_connects"] += 1
                    began = last_hb = last_msg = time.monotonic()
                    hb_id, ok = 100_000, 0
                    while not self.stop.is_set():
                        if time.monotonic() - last_hb > CHAIN_HEARTBEAT_S:
                            hb_id += 1
                            await ws.send(json.dumps({"jsonrpc": "2.0", "id": hb_id, "method": "eth_blockNumber", "params": []}))
                            last_hb = time.monotonic()
                        if time.monotonic() - last_msg > CHAIN_HEARTBEAT_S * 3:
                            raise TimeoutError("chain socket silent")
                        if time.monotonic() - began > 600 and self.chain_wallets() != group:
                            break                           # the list of traders has changed: subscribe again
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=1.0)
                        except asyncio.TimeoutError:
                            continue
                        last_msg = time.monotonic()
                        try:
                            msg = json.loads(raw)
                        except ValueError:
                            continue
                        if isinstance(msg.get("id"), int) and 1 <= msg["id"] <= len(parts):
                            if msg.get("error"):
                                raise RuntimeError(f"eth_subscribe: {msg['error']}")
                            ok += 1
                            if ok == len(parts):
                                backoff = 1.0
                                jlog("chain_subscribed", wallets=len(group), subscriptions=ok)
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
        """Recent trades of one wallet; with start= reads the whole window page by page and only remembers it."""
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
            self.on_trade(r, "poll", old=bool(start))

    async def poll_loop(self, battle: bool):
        period = POLL_S if battle else POLL_SANDBOX_S
        while not self.stop.is_set():
            members = [w for w in self.group_set if self.money(w) == battle]
            if not members:
                await self.sleep(10)
            for w in members:
                if self.stop.is_set():
                    return
                self.loop_task(self.poll_wallet(w))
                await self.sleep(period / len(members))

    def loop_task(self, coro):
        t = asyncio.get_running_loop().create_task(coro)
        t.add_done_callback(lambda x: x.exception() if not x.cancelled() else None)

    async def backfill(self, wallets):
        """Earlier trades of the traders: positions they already have are known and not copied."""
        start = int(time.time() - BACKFILL_DAYS * DAY)
        await asyncio.gather(*(self.poll_wallet(w, start) for w in wallets))

    # ---- statistics
    def battle_split(self) -> dict:
        """Closed money bets per trader: [n, win rate, ROI, P/L]."""
        out = {}
        for c in self.st["closed"]:
            for k in ("all", c["trader"]):
                out.setdefault(k, []).append(c)
        return {k: [len(x), round(sum(c["won"] for c in x) / len(x), 2), round(sum(c["pnl"] for c in x) / max(1e-9, sum(c["cost"] for c in x)), 3),
                    round(sum(c["pnl"] for c in x), 2)] for k, x in out.items()}

    def level_split(self) -> dict:
        """Closed money bets per level: [n, win rate, ROI, P/L, ROI without the best trader]."""
        out = {}
        for lv in ("battle", "advance"):
            x = [c for c in self.st["closed"] if (c.get("level") or "battle") == lv]
            if not x:
                continue
            by = defaultdict(float)
            for c in x:
                by[c["wallet"]] += c["pnl"]
            top = max(by, key=by.get)
            y = [c for c in x if c["wallet"] != top]
            roi = [sum(c["pnl"] for c in q) / max(1e-9, sum(c["cost"] for c in q)) for q in (x, y)]
            out[lv] = [len(x), round(sum(c["won"] for c in x) / len(x), 2), round(roi[0], 3), round(sum(c["pnl"] for c in x), 2), round(roi[1], 3)]
        return out

    def levels(self) -> dict:
        out = {"battle": 0, "advance": 0, "sandbox": 0, "reserve": 0}
        for w in self.st["traders"]:
            out[self.level(w)] += 1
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
            o = self.st["open"].values()
            jlog("status", mode=MODE, **self.levels(), queue=len(self.queue), signals=self.st["signals"], missed=self.st["missed"], open=len(o),
                 in_bets=round(sum(p["cost"] for p in o), 2), unrealized=round(sum(p["shares"] * p.get("mark", p["avg"]) - p["cost"] for p in o), 2),
                 closed=len(self.st["closed"]), realized=self.st["realized"], capital=round(self.deposit(), 2), halted=self.halted(),
                 pending=len(self.st["pending"]), redeem=len(self.st["redeem"]), split=json.dumps(self.level_split(), separators=(",", ":")), copies_open=len(self.st["copies"]),
                 insiders=len(self.st["insiders"]), balance=await self.balance(),
                 lag_s=json.dumps({k: round(sorted(v)[len(v) // 2], 1) for k, v in self.lags.items() if v}),
                 **dict(self.stats))
            cutoff = time.time() - max(BACKFILL_DAYS, 1) * DAY
            for tok in [k for k, t in self.tokens.items() if all(e.last_ts < cutoff for e in t.traders.values())]:
                del self.tokens[tok]                        # "fired" keeps the memory that this market had its signal
            if len(self.seen) > 1_500_000:
                self.seen = set(list(self.seen)[-500_000:])
            for name, top in (("chain_tx", 200_000), ("api_tx", 1_500_000)):
                x = getattr(self, name)
                if len(x) > top:
                    setattr(self, name, set(list(x)[-top // 3:]))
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
        jlog("start", version=VERSION, env=ENV_PATH, mode=MODE, **self.levels(), stake=STAKE_MODE + (f" {STAKE_PCT}%" if STAKE_MODE != "tiers" else ""),
             capital=round(self.deposit(), 2), open=len(self.st["open"]), pending=len(self.st["pending"]), realized=self.st["realized"],
             in_advance=",".join(short(w) for w in self.group_set if self.level(w) == "advance"),
             in_battle=",".join(short(w) for w in self.group_set if self.level(w) == "battle"))
        if MODE == "live":
            await self.init_live()
        await self.backfill(self.group_set)
        self.save()
        jlog("backfill_done", tokens=len(self.tokens), trades=self.stats["trades_poll"],
             feeds="chain+rtds+poll" if POLYGON_WS_URL else "rtds+poll (no POLYGON_WS_URL)")
        await asyncio.gather(self.chain_loop(), self.rtds_loop(), self.poll_loop(True), self.poll_loop(False), self.resolve_loop(), self.pending_loop(),
                             self.screen_loop(), self.save_loop(), self.status_loop())


def report():
    """Short summary of the state file for a human."""
    if not os.path.exists(STATE_FILE):
        raise SystemExit(f"no state yet: {STATE_FILE}")
    b = Bot()
    b.st.update(json.load(open(STATE_FILE)))
    s, lv = b.st, b.levels()
    o = s["open"].values()
    print(f"{NAME} · {MODE} · capital ${b.deposit():.2f} (start ${START_DEPOSIT:.0f}) · open {len(o)} bets for ${sum(p['cost'] for p in o):.2f} · closed {len(s['closed'])}")
    print(f"levels: battle {lv['battle']}, advance {lv['advance']}, sandbox {lv['sandbox']}, reserve {lv['reserve']} · copies waiting for a result {len(s['copies'])}")
    e = top = START_DEPOSIT
    dd = 0.0
    for c in s["closed"]:
        e += c["pnl"]
        top = max(top, e)
        dd = max(dd, 1 - e / top)
    print(f"max drawdown by closed bets {dd:.0%}")
    ls = b.level_split()
    if ls:
        print("\nlevel            n   win    ROI     P/L   ROI without the best trader")
        for k, (n, win, roi, pnl, wo) in ls.items():
            print(f"{k:<14}{n:>4}  {win:>4.0%}  {roi:>+5.0%}  {pnl:>+7.2f}   {wo:>+5.0%}")
    sp = b.battle_split()
    if sp:
        print("\nmoney bets       n   win    ROI     P/L")
        for k, (n, win, roi, pnl) in sorted(sp.items(), key=lambda t: (t[0] != "all", -t[1][3])):
            print(f"{k:<14}{n:>4}  {win:>4.0%}  {roi:>+5.0%}  {pnl:>+7.2f}")
    print("\ntrader      level     events  new     z  per share  last10  copied")
    tr = sorted(((form(t), w, t) for w, t in s["traders"].items()), key=lambda r: ({"battle": 0, "advance": 1, "sandbox": 2}.get(b.level(r[1]), 3), -r[0]["z"]))
    for x, w, t in [r for r in tr if r[0]["n"] or b.money(r[1])][:60]:
        print(f"{short(w):<12}{b.level(w):<9}{x['n']:>6}{len(t['ev']):>5}{x['z']:>7.2f}{x['mean']:>+9.3f}   {'' if x['recent'] is None else format(x['recent'], '+.3f'):>6}  {t['filled']}/{t['signals']}")
    if s["insiders"]:
        print(f"\ninsiders watched {len(s['insiders'])}, winners {sum(any(q.get('pay') == 1.0 for q in d['bets'].values()) for d in s['insiders'].values())}")
        for k, (n, win, roi) in s["ins_stat"].items():
            print(f"  {k}: copies {n}, won {win}, ROI {roi / n:+.0%}")


if __name__ == "__main__":
    if MODE not in ("paper", "live") or STAKE_MODE not in ("flat", "tiers"):
        raise SystemExit("MODE must be paper or live, STAKE_MODE flat or tiers")
    if REPORT:
        report()
        raise SystemExit(0)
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
