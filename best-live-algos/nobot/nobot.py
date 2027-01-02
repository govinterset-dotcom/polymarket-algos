#!/usr/bin/env python3
"""nobot — погодные рынки Polymarket: частные станции увидели, что градус пройден, раньше METAR. Покупаем НЕТ на этом градусе.
Ядро: прогноз следующей сводки = последний METAR + медиана изменений вышек с момента этой сводки. Уровень вышек и старые поправки не используются.
Градус считаем пройденным, если прогноз ушёл за его границу хотя бы на «запас», а вышек со свежими показаниями не меньше «вышек».
Ярус = имя:запас°:вышек. Один градус = один сигнал яруса. Вышла новая сводка — старый прогноз недействителен, поиск прекращается.
Перед каждой покупкой условие проверяется заново. MODE=paper без денег. На деньги играет только MONEY_TIER, пока он не задан, денег бот не тратит.
Запуск: python3 nobot.py       Отчёт: python3 nobot.py report
"""
import asyncio, calendar, datetime as D, json, math, os, re, sqlite3, statistics as S, sys, time, urllib.error, urllib.parse, urllib.request
from bisect import bisect_right
from decimal import Decimal, ROUND_DOWN
from zoneinfo import ZoneInfo

HERE = os.path.dirname(os.path.abspath(__file__))
def env(p):
    if os.path.exists(p):
        for l in open(p, encoding='utf-8'):
            l = l.split('#')[0].strip()
            if '=' in l: k, v = l.split('=', 1); os.environ.setdefault(k.strip(), v.strip())
env(os.path.join(HERE, 'nobot.env'))
E = os.environ.get
TIERS = {}
for _t in E('CORE_TIERS', 'K2:0.2:3,K1:0.1:3,K0:0.0:3').split(','):
    _p = [x.strip() for x in _t.split(':')]
    if len(_p) != 3: sys.exit('CORE_TIERS: нужен вид имя:запас:вышек, например K2:0.2:3')
    TIERS[_p[0]] = (float(_p[1]), int(_p[2]))
    if TIERS[_p[0]][0] < 0 or TIERS[_p[0]][1] < 1: sys.exit('CORE_TIERS: запас не может быть меньше 0, вышек не меньше 1')
MODE, LIVE_TIER = E('MODE', 'paper').lower(), E('MONEY_TIER', '').strip()
if MODE not in ('paper', 'live') or LIVE_TIER and LIVE_TIER not in TIERS: sys.exit('MODE должен быть paper или live, а MONEY_TIER одним из CORE_TIERS')
NOMONEY = MODE == 'live' and not LIVE_TIER      # старый env с MODE=live не должен сам пустить новое ядро на деньги
if NOMONEY: MODE = 'paper'
DEP0, PCT, MAXP = float(E('START_DEPOSIT', '100')), float(E('STAKE_PCT', '5')), float(E('PRICE_CAP', '0.95'))
MINUSD, MAXUSD, MAXDD = float(E('MIN_ORDER_USD', '5')), float(E('MAX_ORDER_USD', '0') or 0), float(E('MAX_DRAWDOWN_PCT', '30') or 0)
HUNT, LEFT, EVERY = float(E('HUNT_SEC', '1800')), float(E('MIN_HOURS_LEFT', '1')), float(E('METAR_EVERY', '30'))
RADIUS, PERH, MAXAGE = float(E('RADIUS_KM', '10')), float(E('NETATMO_PER_HOUR', '450')), float(E('MAX_AGE_MIN', '20')) * 60
HOURMIN = float(E('HOUR_MIN_PCT', '0') or 0)   # деньги: не покупаем в часы, когда рекорд обновляется реже; 0 = выключить
HOT, WARM, IDLE, CITYERR = float(E('HOT_SEC', '75')), float(E('WARM_SEC', '240')), min(600, float(E('IDLE_SEC', '600'))), int(E('CITY_MAX_ERRORS', '2'))
MINP, BOOK, KEEP = float(E('PRICE_MIN', '0.02')), float(E('BOOK_SEC', '60')), float(E('KEEP_DAYS', '14'))
HLS = [x for x in (('lowest', -1), ('highest', 1)) if x[0] in E('SIDES', 'highest,lowest')]
ONLY = {x.strip().upper() for x in E('AIRPORTS', '').split(',') if x.strip()}
DB, NENV = E('NOBOT_DB', os.path.join(HERE, 'nobot.db')), E('NETATMO_ENV', os.path.join(HERE, 'netatmo.env'))
AWC = E('AWC_URL', 'https://aviationweather.gov/api/data/metar'); NAPI = E('NETATMO_API', 'https://api.netatmo.com')
GAMMA, CLOB = E('GAMMA_URL', 'https://gamma-api.polymarket.com'), E('CLOB_URL', 'https://clob.polymarket.com')
PUB, GAP = 240, 4500      # сводка видна через ~4 мин; если последней сводке больше GAP секунд, прогноза нет
# ---- builder attribution (LICENSE, section 3): goes with every live order, keep it in derivatives
BUILDER_ADDRESS = "0xd61e22734b257afc0710f6b530a0abc244eac34f"
BUILDER_CODE = "0xcd125f8d13ec24d28c7f5f0d7f1809dcf1ce83d3125a17738dbae34508117ede"
BUILDER_FEE = float(E("BUILDER_FEE", "0.01") or 0)   # builder fee, share of the money spent, on top of the exchange fee; bookkeeping only
ST = {l.split()[0]: l.split()[1:] for l in '''EGLC london Europe/London
LFPB paris Europe/Paris
RKSI seoul Asia/Seoul
LTAC ankara Europe/Istanbul
NZWN wellington Pacific/Auckland
EDDM munich Europe/Berlin
RJTT tokyo Asia/Tokyo
ZSPD shanghai Asia/Shanghai
LIMC milan Europe/Rome
EPWA warsaw Europe/Warsaw
ZBAA beijing Asia/Shanghai
ZUUU chengdu Asia/Shanghai
ZGSZ shenzhen Asia/Shanghai
UUWW moscow Europe/Moscow
EHAM amsterdam Europe/Amsterdam
EFHK helsinki Europe/Helsinki
OEJN jeddah Asia/Riyadh
OPKC karachi Asia/Karachi
KLGA nyc America/New_York
KMIA miami America/New_York
KAUS austin America/Chicago
KLAX los-angeles America/Los_Angeles
SBGR sao-paulo America/Sao_Paulo
MMMX mexico-city America/Mexico_City
LLBG tel-aviv Asia/Jerusalem
LEMD madrid Europe/Madrid
KHOU houston America/Chicago
KSEA seattle America/Los_Angeles
VILK lucknow Asia/Kolkata
RCSS taipei Asia/Taipei
ZUCK chongqing Asia/Shanghai
ZHHH wuhan Asia/Shanghai
LTFM istanbul Europe/Istanbul
RKPK busan Asia/Seoul
FACT cape-town Africa/Johannesburg
ZGGG guangzhou Asia/Shanghai
ZSQD qingdao Asia/Shanghai
KDAL dallas America/Chicago
KATL atlanta America/New_York
KORD chicago America/Chicago
KSFO san-francisco America/Los_Angeles
SAEZ buenos-aires America/Argentina/Buenos_Aires
CYYZ toronto America/Toronto
KDEN denver America/Denver
WSSS singapore Asia/Singapore
WMKK kuala-lumpur Asia/Kuala_Lumpur
RPLL manila Asia/Manila
MPMG panama-city America/Panama'''.split('\n')}
CITY = {
    "CYYZ": (43.677, -79.631), "EDDM": (48.354, 11.786), "EFHK": (60.317, 24.963), "EGLC": (51.505, 0.055), "EHAM": (52.309, 4.764),
    "EPWA": (52.166, 20.967), "FACT": (-33.965, 18.602), "KATL": (33.637, -84.428), "KAUS": (30.195, -97.670), "KDAL": (32.847, -96.852),
    "KDEN": (39.862, -104.673), "KHOU": (29.645, -95.279), "KLAX": (33.943, -118.408), "KLGA": (40.779, -73.880), "KMIA": (25.793, -80.291),
    "KORD": (41.979, -87.905), "KSEA": (47.449, -122.309), "KSFO": (37.619, -122.375), "LEMD": (40.472, -3.561), "LFPB": (48.969, 2.441),
    "LIMC": (45.631, 8.728), "LLBG": (32.011, 34.887), "LTAC": (40.128, 32.995), "LTFM": (41.262, 28.742), "MMMX": (19.436, -99.072),
    "MPMG": (8.973, -79.556), "NZWN": (-41.327, 174.805), "OEJN": (21.680, 39.157), "OPKC": (24.907, 67.161), "RCSS": (25.070, 121.552),
    "RJTT": (35.553, 139.781), "RKPK": (35.180, 128.938), "RKSI": (37.469, 126.451), "RPLL": (14.509, 121.020), "SAEZ": (-34.822, -58.536),
    "SBGR": (-23.432, -46.470), "UUWW": (55.592, 37.262), "VILK": (26.761, 80.889), "WMKK": (2.746, 101.710), "WSSS": (1.350, 103.994),
    "ZBAA": (40.080, 116.585), "ZGGG": (23.392, 113.299), "ZGSZ": (22.639, 113.811), "ZHHH": (30.784, 114.208), "ZSPD": (31.143, 121.805),
    "ZSQD": (36.362, 120.087), "ZUCK": (29.719, 106.642), "ZUUU": (30.579, 103.947),
}
DISP, BK = {}, {}      # {аэропорт: когда рекордный градус последний раз был спорным}, последние записанные стаканы
OBS, EVT, RD, KM, PRED = {}, {}, {}, {}, {}   # сводки {аэропорт:{время:°C}}, рынки, показания {аэропорт:{станция:[( время,°C)]}}, расстояния
now = time.time


def log(*a): print(time.strftime('%m-%d %H:%M:%S', time.gmtime()), *a, flush=True)
def half(x): return math.floor(x + .5 + 1e-9)
def unit(t, s): return half(t * 9 / 5 + 32) if s[0] == 'K' else half(t)


def http(url, q=None, body=None, tries=3, raw=False, head=None):
    if q: url += '?' + urllib.parse.urlencode(q)
    err = None
    for i in range(tries):
        try:
            r = urllib.request.Request(url, data=json.dumps(body).encode() if body is not None else None, headers={'User-Agent': 'Mozilla/5.0 nobot', 'Content-Type': 'application/json', **(head or {})})
            with urllib.request.urlopen(r, timeout=20) as x: t = x.read().decode('utf-8', 'replace')
            return t if raw else json.loads(t)
        except urllib.error.HTTPError as e:
            if e.code in (400, 404, 422): return None
            err = f'код {e.code}'
            if e.code in (401, 403, 429): break
        except Exception as e: err = type(e).__name__
        time.sleep(1 + 2 * i)
    raise RuntimeError(f'{url.split("?")[0]}: {err}')


# ---------------------------------------------------------------- сводки
def temp(m):
    b, _, r = m.partition(' RMK'); t = re.search(r'\bT([01])(\d{3})[01]\d{3}\b', r)
    if t: return (-1 if t[1] == '1' else 1) * int(t[2]) / 10
    t = re.search(r' (M?)(\d\d)/(?:M?\d\d)?(?= |$|=)', b)
    return (-1 if t[1] else 1) * int(t[2]) if t else None


def take(text):
    """Разбирает сырые METAR. SPECI не считаем: по правилам рынка они не участвуют."""
    new = []; base = D.datetime.now(D.timezone.utc)
    for l in text.splitlines():
        m = re.search(r'\b([A-Z]{4}) (\d\d)(\d\d)(\d\d)Z\b', l)
        if not m or m[1] not in ST or l.lstrip().startswith('SPECI'): continue
        T = temp(l)
        if T is None: continue
        for b in (-1, 0, 1, 2, 3):
            x = base - D.timedelta(days=b)
            if x.day == int(m[2]):
                o = int(x.replace(hour=int(m[3]), minute=int(m[4]), second=0, microsecond=0).timestamp())
                if -1500 < base.timestamp() - o < 3.2 * 86400:
                    q = OBS.setdefault(m[1], {})
                    if q.get(o) != T: q[o] = T; new.append((m[1], o, T))
                break
    for q in OBS.values():
        for o in [o for o in q if o < now() - 3.2 * 86400]: del q[o]
    return new


def metars(hours, ids=None):
    """Сводки. Сервис отдаёт не больше 400 строк за запрос, поэтому длинную историю просим по частям (см. history)."""
    x = http(AWC, {'ids': ','.join(ids or [a for a in ST if not ONLY or a in ONLY]), 'format': 'raw', 'hours': hours}, raw=True) or ''
    r = take(x)
    if db:
        t = now() - (hours + 1) * 3600
        db.executemany('insert or ignore into obs values(?,?,?)', [(a, o, v) for a in (ids or OBS) for o, v in OBS.get(a, {}).items() if o > t]); db.commit()
    return x.count('\n') + 1 if ids else r


def history(aps, hours):
    """История по два аэропорта за раз. Если ответ всё равно упёрся в предел, просим по одному."""
    for i in range(0, len(aps), 2):
        p = aps[i:i + 2]
        try:
            if metars(hours, p) >= 395 and len(p) > 1:
                for a in p: metars(hours, [a]); time.sleep(1)
        except RuntimeError as x: log('история сводок', *p, x)
        time.sleep(1)


def holes():
    """Аэропорты, где местные сутки покрыты сводками не полностью: без этого рекорд дня неизвестен и сигналов быть не может."""
    return [a for a in ST if (not ONLY or a in ONLY) and a in RD and not state(a, OBS.get(a, {}), 1)]


def day0(s, t):
    z = ZoneInfo(ST[s][1]); d = D.datetime.fromtimestamp(t, z).date()
    a = D.datetime(d.year, d.month, d.day, tzinfo=z); n = d + D.timedelta(days=1)
    return d, a.timestamp(), D.datetime(n.year, n.month, n.day, tzinfo=z).timestamp()


def state(s, obs, sg, upto=None):
    """Положение дел на последнюю сводку: рекордный градус, отскок, темп. sg=+1 максимум, -1 минимум."""
    if not obs: return None
    last = max(o for o in obs if upto is None or o <= upto); d, a, b = day0(s, last)
    t = sorted(o for o in obs if a <= o <= last)
    if not t or t[0] - a > 2 * 3600 or any(y - x > 2.3 * 3600 for x, y in zip(t, t[1:])): return None   # в сутках дыра
    run = rec = None; cur = []
    for o in t:
        x, v = obs[o] * sg, unit(obs[o], s) * sg
        run = x if run is None else max(run, x); rec = v if rec is None else max(rec, v)
        cur.append(rec - (run - x))
    return dict(s=s, day=d, ts=last, h=(last - a) / 3600, k=rec * sg, drop=run - obs[last] * sg, tempo=cur[-1] - cur[-3] if len(cur) > 2 else None,
                T=obs[last], run=run * sg, end=b)


# ---------------------------------------------------------------- станции Netatmo
class Netatmo:
    KEYS = ('NETATMO_CLIENT_ID', 'NETATMO_CLIENT_SECRET', 'NETATMO_REFRESH_TOKEN')

    def __init__(self):
        if not os.path.exists(NENV): sys.exit('Нет файла netatmo.env рядом с ботом')
        self.e = dict(l.strip().split('=', 1) for l in open(NENV, encoding='utf-8') if '=' in l and not l.startswith('#')); self.e = {k.strip(): v.strip().strip('"\'') for k, v in self.e.items()}
        miss = [k for k in self.KEYS if not self.e.get(k)]
        if miss: sys.exit('В netatmo.env не заполнено: ' + ', '.join(miss))
        self.tok, self.exp = None, 0

    def auth(self):
        q = {'grant_type': 'refresh_token', 'refresh_token': self.e[self.KEYS[2]], 'client_id': self.e[self.KEYS[0]], 'client_secret': self.e[self.KEYS[1]]}
        try:
            with urllib.request.urlopen(urllib.request.Request(NAPI + '/oauth2/token', urllib.parse.urlencode(q).encode()), timeout=30) as r: j = json.load(r)
        except urllib.error.HTTPError as x:
            if x.code in (400, 401, 403): sys.exit(f'Netatmo не принял ключи (код {x.code}). Создай новый refresh token и впиши его в netatmo.env')
            raise RuntimeError(f'вход Netatmo: код {x.code}')
        self.tok, self.exp = j['access_token'], now() + int(j.get('expires_in', 10800)) - 300
        if j.get('refresh_token'):      # токен меняется при каждом обновлении, сохраняем сразу
            self.e[self.KEYS[2]] = j['refresh_token']; p = NENV + '.tmp'
            with os.fdopen(os.open(p, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'w', encoding='utf-8') as f: f.writelines(f'{k}={v}\n' for k, v in self.e.items())
            os.replace(p, NENV)

    def poll(self, ap):
        if now() > self.exp: self.auth()
        la, lo = CITY[ap]; dy = RADIUS / 111.2; dx = dy / math.cos(math.radians(la)); n = 0
        q = {'lat_ne': la + dy, 'lon_ne': lo + dx, 'lat_sw': la - dy, 'lon_sw': lo - dx, 'required_data': 'temperature', 'filter': 'false'}
        try: j = http(NAPI + '/api/getpublicdata', q, tries=2, head={'Authorization': 'Bearer ' + self.tok})
        except RuntimeError as x:
            if 'код 401' in str(x) or 'код 403' in str(x): self.exp = 0
            raise
        for s in (j or {}).get('body') or []:
            loc = (s.get('place') or {}).get('location')
            if not loc: continue
            d = km(la, lo, loc[1], loc[0])
            if d > RADIUS: continue
            for m in (s.get('measures') or {}).values():
                ty = m.get('type') or []
                if 'temperature' not in ty or not m.get('res'): continue
                t = max(m['res'], key=int); v = m['res'][t][ty.index('temperature')]; t = int(t)
                if v is not None and now() - t < 7200: n += 1; add(ap, s['_id'], t, float(v), d)
                break
        return n


def km(a, b, c, d):
    p = math.radians; x = math.sin(p(c - a) / 2) ** 2 + math.cos(p(a)) * math.cos(p(c)) * math.sin(p(d - b) / 2) ** 2
    return 12742 * math.asin(math.sqrt(x))


def add(ap, sid, t, v, d, save=True):
    r = RD.setdefault(ap, {}).setdefault(sid, []); KM[sid] = d
    if r and r[-1][0] >= t: return
    r.append((t, v))
    while r and r[0][0] < t - 3 * 86400: r.pop(0)
    if save: db.execute('insert or ignore into rd(ap,sid,ts,t,km,seen) values(?,?,?,?,?,?)', (ap, sid, t, v, d, int(now())))


# ---------------------------------------------------------------- условие
def native(t, s): return t * 9 / 5 + 32 if s[0] == 'K' else t


def base(ts, r, o):
    """Показание вышки в момент сводки o: между двумя соседними замерами (каждый не дальше 15 мин), а если сосед один, то он не дальше 5 мин."""
    i = bisect_right(ts, o); a = r[i - 1] if i and o - ts[i - 1] <= 900 else None; b = r[i] if i < len(r) and ts[i] - o <= 900 else None
    if a and b: return a[1] + (b[1] - a[1]) * (o - a[0]) / (b[0] - a[0])
    return a[1] if a and o - a[0] <= 300 else b[1] if b and b[0] - o <= 300 else None


def shift(ap, last, t=None):
    """Ядро. Медиана изменений вышек (°C) с момента сводки last: (изменение, вышек, время самого свежего показания) или None."""
    t = t or now(); D_ = []; fresh = 0
    for r in RD.get(ap, {}).values():
        n = bisect_right(r, (t, 99)); r = r[max(0, n - 400):n]
        if not r or t - r[-1][0] > MAXAGE or r[-1][0] <= last: continue          # старое показание или вышка не мерила после сводки
        ts = [x[0] for x in r]; w = [x[1] for x in r[bisect_right(ts, ts[-1] - 21600):]]
        if len(w) >= 12 and max(w) - min(w) < .15: continue                      # 6 часов одно и то же число: датчик застыл
        b = base(ts, r, last)
        if b is not None: D_.append(r[-1][1] - b); fresh = max(fresh, r[-1][0])
    return (S.median(D_), len(D_), fresh) if D_ else None


def forecast(ap, t=None):
    """Прогноз следующей сводки, °C: (прогноз, вышек, время свежего показания, время последней сводки) или None."""
    t = t or now(); o = OBS.get(ap)
    if not o: return None
    last = max(o)
    if t - last > GAP + PUB: return None
    q = shift(ap, last, t)
    return (o[last] + q[0], q[1], q[2], last) if q else None


def over(ap, sg, lo, hi, est):
    """На сколько °C прогноз ушёл за границу градуса lo..hi. Минус: ещё не дошёл."""
    return (native(est, ap) * sg - (hi + .5 if sg > 0 else -(lo - .5))) / (1.8 if ap[0] == 'K' else 1)


def hot(ap):
    """До нового рекорда по прогнозу меньше 0,6°? Тогда аэропорт опрашиваем часто, остальных реже."""
    f = forecast(ap)
    if not f: return False
    for hl, sg in HLS:
        st = state(ap, OBS[ap], sg)
        if st and over(ap, sg, st['k'], st['k'], f[0]) >= -.6: return True
    return False


# ---------------------------------------------------------------- рынок
def rng(t):
    n = [int(x) for x in re.findall(r'(?<!\d)-?\d+', re.sub(r'(\d)\s*[-\u2013]\s*(\d)', r'\1 \2', t))]
    if 'below' in t or 'lower' in t: return -999, n[0]
    if 'higher' in t or 'above' in t: return n[0], 999
    return (n[0], n[1]) if len(n) > 1 else (n[0], n[0])


def event(s, hl, d):
    k = (s, hl, d); c = EVT.get(k)
    if c and (c[1] or now() - c[0] < 900): return c[1]
    slug = f'{hl}-temperature-in-{ST[s][0]}-on-{calendar.month_name[d.month].lower()}-{d.day}-{d.year}'
    j = http(GAMMA + '/events', {'slug': slug}); B = []
    for m in (j[0]['markets'] if j else []):
        if m.get('clobTokenIds') and m.get('groupItemTitle'):
            f = m.get('feeSchedule') or {}; o = [x.lower() for x in json.loads(m.get('outcomes') or '["Yes","No"]')]
            B.append((*rng(m['groupItemTitle']), json.loads(m['clobTokenIds'])[o.index('no')], str(m['id']), m['groupItemTitle'], float(f.get('rate') or 0) if m.get('feesEnabled') else 0))
    EVT[k] = (now(), B)
    if len(EVT) > 400:
        for q in sorted(EVT, key=lambda q: EVT[q][0])[:200]: del EVT[q]
    return B


def books(toks):
    K = {}
    for i in range(0, len(toks), 100):
        for b in http(CLOB + '/books', body=[{'token_id': t} for t in toks[i:i + 100]], tries=2) or []: K[b['asset_id']] = b.get('asks') or []
    return K


def watch():
    """Раз в BOOK_SEC: стаканы НЕТ на рекордном градусе и следующем за ним. Отмечаем, где рекорд спорный, и пишем стакан, если он изменился."""
    W = []
    for ap in list(RD):
        o = OBS.get(ap)
        if not o: continue
        for hl, sg in HLS:
            st = state(ap, o, sg)
            if not st or now() - st['ts'] > 2.3 * 3600 or not 0 < st['end'] - now() < 86400: continue
            b = sorted((x for x in event(ap, hl, st['day']) if (x[1] >= st['k'] if sg > 0 else x[0] <= st['k'])), key=lambda x: x[0] * sg)[:2]
            W += [(ap, hl, str(st['day']), n == 0, x) for n, x in enumerate(b)]
    if not W: return
    K = books([x[4][2] for x in W]); t = int(now())
    for ap, hl, day, rec, (lo, hi, tok, mid, lab, fee) in W:
        if tok not in K: continue
        A = sorted((float(x['price']), float(x['size'])) for x in K[tok]); best = A[0][0] if A else None; av = sum(p * z for p, z in A if p <= MAXP + 1e-9)
        if rec and best is not None and MINP <= best <= MAXP and (hi < 900 if hl == 'highest' else lo > -900):
            DISP[ap] = t
            db.execute('insert into dis(ap,hl,day,lo,hi,label,first,last,ask,usd) values(?,?,?,?,?,?,?,?,?,?) on conflict(ap,hl,day,lo) do update set last=excluded.last,ask=excluded.ask,usd=max(usd,excluded.usd)', (ap, hl, day, lo, hi, lab, t, t, best, av))
        top = json.dumps([[p, round(z)] for p, z in A[:5]])
        if best is not None and .02 <= best <= .995 and BK.get(tok) != top: BK[tok] = top; db.execute('insert or ignore into bk values(?,?,?,?,?,?,?)', (tok, t, ap, day, lo, best, top))
    if len(BK) > 2000: BK.clear()
    db.commit()


def usd_down(x): return float(Decimal(str(max(x, 0.))).quantize(Decimal('0.01'), rounding=ROUND_DOWN))
def mode_of(t): return 'live' if MODE == 'live' and t == LIVE_TIER else 'paper'


def money(t):
    """(депозит с реинвестом, заморожено в открытых, пик итога, итог) для яруса в его режиме."""
    m = mode_of(t); r = pk = 0.
    for (p,) in db.execute('select pnl from pos where tier=? and mode=? and closed is not null order by closed', (t, m)): r += p; pk = max(pk, r)
    op = db.execute('select coalesce(sum(cost+fee),0) from pos where tier=? and mode=? and closed is null', (t, m)).fetchone()[0]
    return DEP0 + r, op, pk, r


def stake(t):
    """Объём сделки: STAKE_PCT % от текущего депозита, но не меньше MIN_ORDER_USD (на бирже минимум 5 акций)."""
    v = max(money(t)[0] * PCT / 100, MINUSD); return usd_down(min(v, MAXUSD) if MAXUSD > 0 else v)


def fill(asks, usd):
    """Что даст FAK на usd долларов: (акций, потрачено, доступно $ до потолка, лучший аск)."""
    A = sorted((float(x['price']), float(x['size'])) for x in asks); q = c = av = 0
    for p, z in A if A and A[0][0] >= MINP - 1e-9 else []:      # слишком дешёвый НЕТ: рынок уверен, что станция врёт
        if p > MAXP + 1e-9: break
        av += p * z; t = min(z, (usd - c) / p); q += t; c += t * p
    return q, c, av, A[0][0] if A else None


# ---------------------------------------------------------------- ордера на деньги (официальный SDK polymarket-client)
class Live:
    def __init__(self):
        try: from polymarket import AsyncSecureClient
        except ImportError: sys.exit('Для MODE=live нужен пакет polymarket-client в этом же окружении Python')
        if not E('PK'): sys.exit('Для MODE=live впиши PK в nobot.env на сервере')
        self.loop = asyncio.new_event_loop(); kw = {'private_key': E('PK')}
        if E('FUNDER'): kw['wallet'] = E('FUNDER')
        self.c = self.run(AsyncSecureClient.create(**kw)); log(f'live: кошелёк {getattr(self.c, "wallet", None)}, баланс {self.balance()}')

    def run(self, co, sec=25): return self.loop.run_until_complete(asyncio.wait_for(co, sec))

    def balance(self):
        try: return str(getattr(self.run(self.c.get_balance_allowance(asset_type='COLLATERAL')), 'balance', None))
        except Exception as e: return f'не прочитан ({type(e).__name__})'

    def buy(self, sig, tok, usd):
        """Один FAK. Запись в базу ДО отправки, чтобы ни сбой, ни потерянный ответ не спрятали ордер. (акций, $, стоп)"""
        oid = db.execute('insert into ord(sig,tok,usd,sent,state) values(?,?,?,?,?)', (sig, tok, usd, now(), 'sent')).lastrowid; db.commit()
        def end(st, x=None): db.execute('update ord set state=?,xid=? where id=?', (st, x, oid)); db.commit()
        try: r = self.run(self.c.place_market_order(asset_id=str(tok), side='BUY', amount=str(usd), max_price=str(MAXP), order_type='FAK', builder_code=BUILDER_CODE))
        except Exception as e:
            m = f'{type(e).__name__}: {e}'[:250]; low, code, kind = m.lower(), getattr(e, 'status', None), type(e).__name__
            sure = any(x in low for x in ('no orders', 'no match', 'not enough balance', 'failed risk checks', 'expired while held', 'market was cleared', 'min size')) \
                or kind in ('UserInputError', 'SigningError', 'InsufficientLiquidityError', 'InsufficientAllowanceError', 'RateLimitError') or (kind == 'RequestRejectedError' and isinstance(code, int) and 400 <= code < 500)
            log('ордер не прошёл:' if sure else 'ответ по ордеру потерян, уточняю у биржи:', m)
            if sure: end('none')
            return 0, 0, sure and any(x in low for x in ('not enough balance', 'allowance', 'restricted', 'geo', 'region', 'closed only', 'unauthorized', 'banned'))
        if not getattr(r, 'ok', False):
            c = str(getattr(r, 'code', '')); log('ордер отклонён:', c, str(getattr(r, 'message', ''))[:200]); end('none'); return 0, 0, c == 'not_enough_balance'
        c, q, x = float(getattr(r, 'making_amount', 0) or 0), float(getattr(r, 'taking_amount', 0) or 0), str(getattr(r, 'order_id', '') or '') or None
        if c > 0 and q > 0: end('done', x); return q, c, False
        db.execute('update ord set xid=? where id=?', (x, oid)); db.commit(); return 0, 0, False      # принят без отчёта: state остаётся sent

    async def _find(self, tok, sent, xid):
        c = q = 0.
        async for t in self.c.list_account_trades(asset_id=tok, after=str(int(sent) - 5)).iter_items():
            if str(getattr(t, 'trader_side', '')) != 'TAKER' or str(t.side) != 'BUY' or 'FAILED' in str(t.status).upper(): continue
            if xid and str(t.taker_order_id).lower() != xid.lower(): continue
            q += float(t.size); c += float(t.price) * float(t.size)
        return q, c

    def pending(self):
        """Ордера без ясного ответа: спрашиваем биржу, второй ордер по этому сигналу до ответа не шлём."""
        for i, sig, tok, sent, xid in db.execute("select id,sig,tok,sent,xid from ord where state='sent'").fetchall():
            if now() - sent < 5: continue
            try: q, c = self.run(self._find(tok, sent, xid))
            except Exception as e: log('не смог уточнить ордер:', type(e).__name__); continue
            if now() - sent < 90: continue            # даём бирже время показать все исполнения
            db.execute('update ord set state=? where id=?', ('done' if q else 'none', i)); db.commit()
            if q: book(sig, q, c, None)


live = None
def book(sig, q, c, av):
    t, ap, hl, day, lab, fee = db.execute('select tier,ap,hl,day,label,fee from sig where id=?', (sig,)).fetchone(); p = c / q; fe = q * fee * p * (1 - p); m = mode_of(t)
    db.execute('insert into pos(sig,tier,mode,ts,qty,cost,fee,avail) values(?,?,?,?,?,?,?,?) on conflict(sig) do update set qty=qty+excluded.qty,cost=cost+excluded.cost,fee=fee+excluded.fee', (sig, t, m, now(), q, c, fe, av)); db.commit()
    log(f"КУПИЛ ({'ДЕНЬГИ' if m == 'live' else 'бумага'}) {t}: НЕТ {ST[ap][0]} {'минимум' if hl == 'lowest' else 'максимум'} {day} «{lab}»: {q:.2f} шт по {100 * p:.1f}¢ = ${c:.2f}" + (f', до потолка было ${av:.0f}' if av else ''))


db = None
def db_open():
    global db
    db = sqlite3.connect(DB, timeout=30)
    db.executescript('''create table if not exists obs(ap text, ts int, t real, primary key(ap,ts));
      create table if not exists rd(ap text, sid text, ts int, t real, km real, seen int, primary key(sid,ts));
      create table if not exists fc(ap text, ts int, made int, n int, prev real, est real, t real, primary key(ap,ts));
      create table if not exists sig(id integer primary key, tier text, ap text, hl text, day text, lo int, hi int, label text, tok text, mid text, fee real, ts real, rts int, margin real, sd real, n int, yes int, sid text, km real,
        ask0 real, askmin real, avail real, confirmed real, ok int, stake real, stop int, unique(tier,ap,hl,day,lo));
      create table if not exists ord(id integer primary key, sig int, tok text, usd real, sent real, state text, xid text);
      create table if not exists pos(id integer primary key, sig int unique, tier text, mode text, ts real, qty real, cost real, fee real, avail real, closed real, won int, pnl real);
      create table if not exists dis(ap text, hl text, day text, lo int, hi int, label text, first int, last int, ask real, usd real, dead int, unique(ap,hl,day,lo));
      create table if not exists bk(tok text, ts int, ap text, day text, lo int, ask real, top text, primary key(tok,ts));''')
    if 'seen' not in [x[1] for x in db.execute('pragma table_info(rd)')]: db.execute('alter table rd add column seen int')     # старая база
    db.commit()


def check(ap):
    """После свежих показаний: новый прогноз и новые сигналы во всех ярусах."""
    o = OBS.get(ap); f = forecast(ap); new = 0
    if not f: return new
    est, n, fresh, last = f
    if n >= 3: PRED[ap] = (last, est, n, now())
    for hl, sg in HLS:
        st = state(ap, o, sg)
        if not st or st['ts'] != last or not LEFT * 3600 <= st['end'] - now() < 86400: continue
        if over(ap, sg, st['k'], st['k'], est) < 0: continue
        for lo, hi, tok, mid, lab, fee in event(ap, hl, st['day']):
            if (hi < st['k'] or hi >= 900) if sg > 0 else (lo > st['k'] or lo <= -900): continue      # уже умер по METAR или крайний, который умереть не может
            g = over(ap, sg, lo, hi, est)
            for t, (mg, nmin) in TIERS.items():
                if n < nmin or g < mg - 1e-9 or db.execute('select 1 from sig where tier=? and ap=? and hl=? and day=? and lo=?', (t, ap, hl, str(st['day']), lo)).fetchone(): continue
                db.execute('insert into sig(tier,ap,hl,day,lo,hi,label,tok,mid,fee,ts,rts,margin,n) values(?,?,?,?,?,?,?,?,?,?,?,?,?,?)', (t, ap, hl, str(st['day']), lo, hi, lab, tok, mid, fee, now(), last, g, n)); db.commit(); new += 1
                log(f"СИГНАЛ {t}: {ST[ap][0]} {'минимум' if sg < 0 else 'максимум'} {st['day']}, градус «{lab}» пройден | METAR {native(o[last], ap):.1f}, вышки с тех пор {(est - o[last]) * (1.8 if ap[0] == 'K' else 1):+.1f} → прогноз {native(est, ap):.1f}, за границей на {g:+.2f}°C, вышек {n}, показанию {(now() - fresh) / 60:.0f} мин")
    return new


def still(ap, hl, lo, hi, tier):
    """Условие яруса держится прямо сейчас?"""
    f = forecast(ap); return bool(f and f[1] >= TIERS[tier][1] and over(ap, 1 if hl == 'highest' else -1, lo, hi, f[0]) >= TIERS[tier][0] - 1e-9)


# Кривые городов: шанс (%), что рекорд суток по METAR ещё обновится, если сейчас температура на рекорде. По 2 цифры на местный час 0–23:
# станция, максимум, минимум. Построены по сводкам 29 октября – 27 декабря 2026; * = среднее, для станций без своей кривой.
CURVE = {l.split()[0]: l.split()[1:] for l in '''CYYZ 868887848786818896928880613418223136403627222086 787879736456454660758284797985908777686051413377
EDDM 949493939293969898948675543624182122191510050270 737065605343373438465879858989827777645348432755
EFHK 757267656972706867696759473632323532282114131053 757370716863626157566068778388746166686355432651
EGLC 808082858991908786837562463021182020192120150963 787674686461575552598189919294927960575748383056
EHAM 898786827778817977807865422214193140382205040378 747475766961605754576368747781787068676254372353
EPWA 878585868889898687877865513833394750494332231776 797776726457525050534852545355646968646147372466
FACT 999998989797999997989376492817080413222016130998 918472593919123043536260637273726865626955251789
KATL 919396979797989998979794846229121325342314150952 878478736349363442566980716979848383787171684648
KAUS 969592919293939799999792846128070206161816130984 898680756350394058717574798183838075788783654653
KDAL 889095959497989999999997906427050206121313130984 929083746248363340577577767778818080726670675765
KDEN 969695959495989999969185734415061113192016130984 838684766950363338576668707578787782868167523645
KHOU 949491899396999997969386694619020311171614130984 837870605145393128528082726465677476737165645356
KLAX 999996908284909497978965341204020513192016130984 989482654731212439565864767778786863646046343154
KLGA 889094979289929797928882695031161425282926231452 878581725539292535546271767980828485878372502536
KMIA 908990919090949797958157362412040308161613100775 777362483525253038473739474853585456525053494051
KORD 888890959898999999969284673816111524312817110452 837772624842333345596565737677797985857561534653
KSEA 909091888488868488888572584324172430231509060556 807668635956494050656977737175767666646350433035
KSFO 949698969291949799959387725634120304081010110884 898372644830232736466670606473727475645651492933
LEMD 959493959899999999999896918158311407212923140693 939085848171522918286882666465787673585045443486
LFPB 828283828183899193938776614124120809141717151476 717172726860494338455776879289847365595141322358
LIMC 949493908988868691949287734415030313110706050486 888781756547343031436671707273726872777559351975
LLBG 969696959898999999978461331508060714222016130895 939185766037314355666674695653686552465251604274
LTAC 939294999794979999999692836946210807091009071087 898783786963564951668084878988878688877967544171
LTFM 838179798183858685858372583920091121292417241677 817879767071685750535356586069746355524942332458
MMMX 999998959292949799999897886940120105161816130875 969792806235130919536268707276787475756659544166
MPMG 999999989898989999968464351306030613191813110898 796754382818101654587071747060606257503824161684
NZWN 999897969698999999948774584427120708080708110898 706556463524202536373634384545414459585740322263
OEJN 999998969596969999998761331204040718222016130998 958780654533181232536671707273726052637157291995
OPKC 999998979796989999999992744622080507172016130999 979693897860382317536268707273726865625748515296
RCSS 878888909796989998938165462921194037364752433185 756767574635343649667880747577746657433126231957
RJTT 757880818083889395928270564128242113060303040471 828074686157545159606463707779726365695946342571
RKPK 918888919295989999969185735027110613272614231992 918375655445445055566480837765626465585557392092
RKSI 798086919697979696979588765327151825211306020270 827876726657463838444442435360737673737262473572
RPLL 989998979797999998968666453018090514192016130997 938778614326142023355054515253584540505132222192
SAEZ 999897969697989899989484684725130809101616130998 908679705529245054587071747778756865626666483392
SBGR 969899989898999998948775634320101114141613110895 715948392921254461647177808180818278594036363277
UUWW 716969707173767877757164523422182023232221161260 636263636561544848485053534845505357534126161145
VILK 979694959491869598989993693508020213222016130997 959287796442241527537079828383838071543928252488
WMKK 999999999999999999999586684725121309121616130999 767568594837272120245568705640312823141007060668
WSSS 999896959595979999958976624325090504101514130998 847869625039312929424436435557443637302618141078
ZBAA 999894939899999999989586714618030206111213130999 908984716250413750808386736158605861716765462777
ZGGG 929290909497999898979591825934151124373727100790 878274665339282838658586868476686766656363504178
ZGSZ 817881899497999999958572614018060203070706040477 787369645443384354626767687279808178767564483168
ZHHH 858888888989939999989389754417040208131312100783 888172686557413952576982888788797171675945332788
ZSPD 888787899393969694908163401910050405060706060586 868075706961534557769086828690888486837463463070
ZSQD 908790959797949596949075482107061534343027251791 918576686153403756667779808377756655576051383292
ZUCK 868485878992969793898372594018030204080909080786 797465595338272329415875817776777155453723161682
ZUUU 909292908990899094969490745430120303080909080687 958779746251393335517786868484776355535653423176
* 919191919192939595948978624122121116201915130982 848075675746373643556570717273726966635950403068'''.splitlines()}


def chance(ap, hl, t):
    h = D.datetime.fromtimestamp(t, ZoneInfo(ST[ap][1])).hour
    return int(CURVE.get(ap, CURVE['*'])[hl == 'lowest'][2 * h:2 * h + 2])


def trade():
    """Действующие сигналы: FAK на весь объём. Если стакан дал меньше, добираем остаток, пока не вышло HUNT_SEC."""
    C = db.execute("""select s.id,s.tier,s.tok,s.stake,coalesce(p.cost,0),s.ap,s.rts,s.hl,s.ts,s.lo,s.hi from sig s left join pos p on p.sig=s.id where s.ts>? and s.stop is null
        and not exists(select 1 from ord o where o.sig=s.id and o.state='sent') order by s.id""", (now() - HUNT,)).fetchall()
    C = [c for c in C if c[1] in TIERS]
    if not C: return
    K = books(list({c[2] for c in C}))
    for i, t, tok, sz, got, ap, rts, hl, sts, lo, hi in C:
        if tok not in K: continue
        if sz is None: sz = stake(t); db.execute('update sig set stake=? where id=?', (sz, i))
        want = usd_down(sz - got); q, c, av, best = fill(K[tok], want); b = best if best is not None else 9
        if db.execute('select ask0 from sig where id=?', (i,)).fetchone()[0] is None:
            log(f"  цена {t}: НЕТ " + ('продавцов нет' if best is None else f"{100 * b:.1f}¢" + (f', до потолка ${av:.0f}' if av else ' — вне коридора, не берём')))
        db.execute('update sig set ask0=coalesce(ask0,?),askmin=min(coalesce(askmin,9),?),avail=max(coalesce(avail,0),?) where id=?', (b, b, av, i)); db.commit()
        if want < 1 or max(OBS.get(ap) or [0]) > rts: db.execute('update sig set stop=1 where id=?', (i,)); continue
        if not q or not still(ap, hl, lo, hi, t): continue
        if mode_of(t) == 'paper':                       # бумага: один снимок стакана = одно исполнение, ту же ликвидность дважды не берём
            if c >= 1: book(i, q, c, av); db.execute('update sig set stop=1 where id=?', (i,))
            continue
        ch = chance(ap, hl, sts)
        if ch < HOURMIN: log(f'{ST[ap][0]}: час поздний, рекорд обновляется в {ch}% случаев (нужно {HOURMIN:g}%), на деньги не берём'); db.execute('update sig set stop=1 where id=?', (i,)); continue
        if CITYERR and db.execute('select count(*) from sig where tier=? and ap=? and ok=0', (t, ap)).fetchone()[0] >= CITYERR:
            log(f'{ST[ap][0]}: уже {CITYERR} ошибки сигнала, на деньги больше не берём'); db.execute('update sig set stop=1 where id=?', (i,)); continue
        dep, op, pk, r = money(t)
        if MAXDD > 0 and pk - r >= DEP0 * MAXDD / 100: log(f'стоп по просадке {MAXDD:.0f}%: новых покупок нет'); db.execute('update sig set stop=1 where id=?', (i,)); continue
        if op + want > dep + .01: log(f'депозит занят: свободно ${dep - op:.2f}, нужно ${want:.2f}'); db.execute('update sig set stop=1 where id=?', (i,)); continue
        q, c, bad = live.buy(i, tok, want)
        if q: book(i, q, c, av)
        if bad: db.execute('update sig set stop=1 where id=?', (i,))
    db.commit()


def settle():
    for ap, (last, est, n, made) in list(PRED.items()):      # самопроверка ядра: последний прогноз до сводки против самой сводки
        x = [o for o in OBS.get(ap, {}) if o > last]
        if x: y = min(x); db.execute('insert or ignore into fc values(?,?,?,?,?,?,?)', (ap, y, int(made), n, OBS[ap].get(last), est, OBS[ap][y])); PRED.pop(ap)
    for i, t, ap, hl, day, lo, hi, lab in db.execute('select id,tier,ap,hl,day,lo,hi,label from sig where ok is null').fetchall():
        d, a, b = day0(ap, D.datetime.fromisoformat(day + 'T12:00').replace(tzinfo=ZoneInfo(ST[ap][1])).timestamp()); o = OBS.get(ap, {})
        dead = [x for x in sorted(o) if a <= x < b and (unit(o[x], ap) > hi if hl == 'highest' else unit(o[x], ap) < lo)]
        if dead: db.execute('update sig set ok=1,confirmed=? where id=?', (dead[0], i)); log(f"METAR подтвердил {t}: {ST[ap][0]} {day} «{lab}»")
        elif now() > b + 3600 and any(x >= b for x in o): db.execute('update sig set ok=0 where id=?', (i,)); log(f"ОШИБКА СИГНАЛА {t}: {ST[ap][0]} {day} «{lab}» остался жив по METAR")
    for i, ap, hl, day, lo, hi in db.execute('select rowid,ap,hl,day,lo,hi from dis where dead is null').fetchall():
        d, a, b = day0(ap, D.datetime.fromisoformat(day + 'T12:00').replace(tzinfo=ZoneInfo(ST[ap][1])).timestamp()); o = OBS.get(ap, {})
        x = [x for x in sorted(o) if a <= x < b and (unit(o[x], ap) > hi if hl == 'highest' else unit(o[x], ap) < lo)]
        if x or (now() > b + 3600 and any(y >= b for y in o)): db.execute('update dis set dead=? where rowid=?', (x[0] if x else 0, i))
    for i, mid, t, ap, day, lab, q, c, f in db.execute('select p.id,s.mid,s.tier,s.ap,s.day,s.label,p.qty,p.cost,p.fee from pos p join sig s on s.id=p.sig where p.closed is null').fetchall():
        if now() < day0(ap, D.datetime.fromisoformat(day + 'T12:00').replace(tzinfo=ZoneInfo(ST[ap][1])).timestamp())[2]: continue
        m = http(f'{GAMMA}/markets/{mid}')
        if not m or not m.get('closed'): continue
        o = [x.lower() for x in json.loads(m.get('outcomes') or '["Yes","No"]')]; p = float(json.loads(m.get('outcomePrices') or '["0.5","0.5"]')[o.index('no')])
        if p not in (0., 1.): continue
        pnl = q * p - c - f; db.execute('update pos set closed=?,won=?,pnl=? where id=?', (now(), int(p), pnl, i)); log(f"ИТОГ {t}: {ST[ap][0]} {day} «{lab}» {'выиграл' if p else 'проиграл'} {pnl:+.2f}$, депозит яруса ${money(t)[0]:.2f}")
    [db.execute(f'delete from {x} where ts<?', (now() - KEEP * 86400,)) for x in ('rd', 'obs', 'bk')]; db.commit()


def report():
    d = db.execute('select (max(ts)-min(ts))/86400.0 from rd').fetchone()[0] or 0; print(f'Собираем {d:.1f} суток. Коридор цены НЕТ {100 * MINP:.0f}–{100 * MAXP:.0f}¢')
    n, dd, al, usd = db.execute('select count(*),sum(dead>0),sum(dead=0),avg(usd) from dis').fetchone()
    if n: print(f'Спорных рекордных градусов: {n}, умерло {dd or 0}, выжило {al or 0}, ещё открыто {n - (dd or 0) - (al or 0)}; продавали до потолка в среднем ${usd:.0f}')
    F = db.execute('select prev,est,t from fc').fetchall()
    if F: print(f"Самопроверка ядра, сводок {len(F)}: ошибка прогноза {S.fmean(abs(e - y) for p, e, y in F):.2f}°, если просто повторить прошлую сводку {S.fmean(abs(p - y) for p, e, y in F):.2f}°")
    dl = [x for x, in db.execute('select seen-ts from rd where seen is not null order by rowid desc limit 5000')]
    if dl: print(f'Показания вышек доходят до бота через {S.median(dl) / 60:.0f} мин (медиана)')
    for t, (mg, nmin) in TIERS.items():
        a, ok, bad, lead = db.execute('select count(*),sum(ok=1),sum(ok=0),avg((confirmed-ts)/60.0) from sig where tier=?', (t,)).fetchone(); ok, bad = ok or 0, bad or 0
        b, bk, bb = db.execute('select count(*),sum(ok=1),sum(ok=0) from sig where tier=? and ask0 between ? and ?', (t, MINP, MAXP)).fetchone(); bk, bb = bk or 0, bb or 0
        got = db.execute('select count(*) from dis d join sig s on s.ap=d.ap and s.hl=d.hl and s.day=d.day and s.lo=d.lo and s.tier=? where d.dead>0 and s.ts<d.dead', (t,)).fetchone()[0]
        print(f'\nЯрус {t}: прогноз за границей на {mg:g}° и больше, вышек от {nmin}')
        print(f'  все сигналы {a}: верно {ok}, ошибок {bad}' + (f' → {100 * ok / (ok + bad):.0f}%' if ok + bad else '') + (f', раньше сводки на {lead:.0f} мин' if lead is not None else ''))
        print(f'  СПОРНЫЕ {b}: верно {bk}, ошибок {bb}' + (f' → {100 * bk / (bk + bb):.0f}%' if bk + bb else '') + f'; поймано умерших спорных {got} из {dd or 0}')
        for a1, b1 in ((MINP, .7), (.7, .85), (.85, .95)):
            z = [x for x in db.execute('select ask0,ok from sig where tier=? and ok is not null and ask0>? and ask0<=?', (t, a1, b1))]
            if z: print(f'  НЕТ {100 * a1:.0f}–{100 * b1:.0f}¢: верно {sum(x[1] for x in z)}, ошибок {sum(1 - x[1] for x in z)}, средняя цена {100 * S.fmean(x[0] for x in z):.0f}¢')
        p = db.execute('select count(*),sum(cost),sum(qty),avg(avail) from pos where tier=? and mode=?', (t, mode_of(t))).fetchone(); z = db.execute('select count(*),sum(won),sum(pnl),sum(cost),max(pnl) from pos where tier=? and mode=? and closed is not null', (t, mode_of(t))).fetchone()
        print(f"  {'ДЕНЬГИ' if mode_of(t) == 'live' else 'бумага'}: депозит ${money(t)[0]:.2f} (старт ${DEP0:.0f}), следующая ставка ${stake(t):.2f}" + (f', покупок {p[0]}, средняя цена {100 * p[1] / p[2]:.0f}¢' if p[0] else ', покупок пока нет'))
        if z[0]: print(f'  рассчитано {z[0]}, выиграло {z[1]}, итог {z[2]:+.2f}$ ({100 * z[2] / z[3]:+.0f}% на вложенное), без лучшей сделки {z[2] - z[4]:+.2f}$')
    print('\nПоследние сигналы (UTC):')
    for x in db.execute(f"select s.ts,s.tier,s.ap,s.hl,s.day,s.label,s.margin,s.n,s.ask0,s.askmin,s.ok,p.cost/p.qty from sig s left join pos p on p.sig=s.id where s.tier in ({','.join('?' * len(TIERS))}) order by s.id desc limit 25", list(TIERS)):
        pr = lambda v: '-' if v is None or v >= 9 else f'{100 * v:.0f}¢'
        print(time.strftime('%m-%d %H:%M', time.gmtime(x[0])), f"{x[1]} {ST[x[2]][0]}{'мин' if x[3] == 'lowest' else ''} {x[4][5:]} «{x[5]}» за границей {x[6]:+.2f}°, вышек {x[7]} | НЕТ {pr(x[8])}, минимум {pr(x[9])}" + (f' | куплено {100 * x[11]:.0f}¢' if x[11] else ''), '|', {None: 'ждёт', 1: 'верно', 0: 'ОШИБКА'}[x[10]])


def main():
    global live
    if NOMONEY: log('MODE=live, но MONEY_TIER не задан: новое ядро работает на бумаге, деньги не трогаем')
    if MODE == 'live': live = Live()
    net = Netatmo(); net.auth(); aps = [a for a in ST if a in CITY and (not ONLY or a in ONLY)]
    for ap, sid, t, v, d in db.execute('select ap,sid,ts,t,km from rd where ts>? order by ts', (now() - 3 * 86400,)): add(ap, sid, t, v, d, save=False)
    log(f"старт, ядро «METAR + изменение вышек», режим {MODE}. Ярусы {TIERS}" + (f', на деньги только {LIVE_TIER}' if live else '') + f", НЕТ {100 * MINP:.0f}–{100 * MAXP:.0f}¢, ставка {PCT:g}% от депозита = ${stake(LIVE_TIER or next(iter(TIERS))):.2f}, аэропортов {len(aps)}"); [OBS.setdefault(a, {}).__setitem__(o, v) for a, o, v in db.execute('select ap,ts,t from obs where ts>?', (now() - 3 * 86400,))]; history(aps, 60); log(f'сводки есть по {len(OBS)} аэропортам, показаний в памяти {sum(len(r) for z in RD.values() for r in z.values())}, сутки покрыты у {sum(state(a, OBS.get(a, {}), 1) is not None for a in aps)} из {len(aps)}')
    act, near, calls, fast, fails, last, hold = set(aps), set(), [], [], [0], {}, {}; tm = ts = tb = 0; tl = now() - 3300; bad = 0
    while True:
        t = now()
        try:
            if t - tm >= EVERY: tm = t; metars(2)
            if t - tb >= BOOK: tb = t; watch()
            for q in (calls, fast):
                while q and q[0] < t - 3600: q.pop(0)
            # Каждый город со станциями опрашиваем не реже раза в IDLE_SEC, это неприкосновенный запас. Остаток лимита делят спорные: у границы чаще, прочие реже.
            spo = {a for a in act if t - DISP.get(a, 0) < 300}; warm, half = spo & near, spo - near
            free = max(60, PERH - (len(act) - len(warm) - len(half)) * 3600 / IDLE); k = max(1, (len(warm) * 3600 / HOT + len(half) * 3600 / WARM) / free)
            age = {a: t - last.get(a, 0) for a in aps if hold.get(a, 0) <= t}; must = sorted((a for a in age if age[a] >= IDLE), key=lambda a: -age[a])
            more = sorted((a for a in age if age[a] < IDLE and a in spo and age[a] >= (HOT if a in warm else WARM) * k), key=lambda a: (a not in warm, -age[a]))
            for a in must[:3] + more[:4 - min(3, len(must))]:
                if len(calls) >= PERH: break
                if a in more:
                    if len(fast) >= free: continue
                    fast.append(now())
                calls.append(now()); last[a] = now()
                try:
                    if net.poll(a):
                        act.add(a)
                        if check(a): trade()
                        (near.add if hot(a) else near.discard)(a)      # вышка рядом с границей нового рекорда
                    elif a not in RD: act.discard(a); hold[a] = now() + 6 * 3600     # станций рядом нет, проверим позже
                except RuntimeError as x:
                    fails[0] += 1; last.pop(a, 0); hold[a] = now() + (60 if a in warm else 180)     # сбой сервера: спрашиваем снова скоро, а не через IDLE_SEC
                    if not re.search(r'getpublicdata: код 50\d', str(x)): log(a, x)
                    if '429' in str(x): log('Netatmo просит паузу, жду 5 минут'); hold = {x: max(hold.get(x, 0), now() + 300) for x in aps}; break
                time.sleep(.3)
            db.commit()
            if live: live.pending()
            trade()
            if t - ts > 120: ts = t; settle()
            if t - tl > 3600:
                tl = t; h = holes(); history(h, 36) if h else None; h = holes()
                bl = sorted(ST[a][0] for a, z in RD.items() if max((r[-1][0] for r in z.values() if r), default=0) < now() - MAXAGE)
                o = db.execute("select count(*),sum(ok=1),sum(ok=0),(select count(*) from pos),(select sum(pnl) from pos) from sig where tier=?", (next(iter(TIERS)),)).fetchone()
                log(f"работаю: аэропортов со станциями {len(RD)}, сутки покрыты у {len(RD) - len(h)}, прогноз есть у {sum(1 for a in RD if (q := forecast(a)) and q[1] >= 3)}, спорных сейчас {sum(now() - x < 300 for x in DISP.values())}, из них у границы {len(warm)}, без свежих показаний {len(bl)}{': ' + ' '.join(bl) if bl else ''}, запросов за час {len(calls)}, сбоев Netatmo {fails[0]} | ярус {next(iter(TIERS))}: сигналов {o[0]}, верно {o[1] or 0}, ошибок {o[2] or 0} | покупок всего {o[3]}, итог {o[4] or 0:+.2f}$"); fails[0] = 0
            bad = 0
        except Exception as e:
            bad += 1; log('ошибка:', repr(e)[:200]); time.sleep(min(60, 5 * bad))
        time.sleep(max(.5, 5 - (now() - t)))


if __name__ == '__main__':
    db_open()
    if sys.argv[1:] == ['report']: report()
    else:
        try: main()
        except KeyboardInterrupt: pass
