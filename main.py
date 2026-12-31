"""NBA Pinnacle odds-movement tracker  v3.1 (/analysis/baselines: trivial strategies on all games; v3.0: self-healing quota reading, skip-streak alert in /health; v2.9: /analysis/regime: weekly picks vs league-wide home-cover rate; v2.8: guaranteed budget floors per poll kind, open hunt off by default; v2.7: out-of-sample follow-vs-fade test in /calibration; v2.6: /diagnostics/line_bias; v2.5: /diagnostics/spread_audit; v2.4: away spread price stored for EV tool; v2.3: /analysis/momentum: all-games analysis; results for every game; v2.2: CLV standard error and t-stat in /calibration; v2.1: no tracebacks in logs; open-line hunt window, /diagnostics/open, per-kind caps)
FastAPI + MongoDB Atlas + The Odds API (Pinnacle only).
Built-in lessons from the MLB tracker:
  - picks lock `line_at_pick` once and settle against it (settle_version=1 = honest data)
  - lock window is relative to each game's tip-off, not a fixed clock time
  - post-tip odds are never stored (no live-odds pollution)
  - CLV is tracked from day one; edge claim needs n>=MIN_N and Wilson LB > -110 breakeven
  - HEAD supported on "/" (UptimeRobot), credit-budget governor for the free API tier
"""
import os, re, math, threading, time, logging
from datetime import datetime, timedelta, timezone
import requests
from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from pymongo import MongoClient, ASCENDING, DESCENDING

API_KEY = os.environ["ODDS_API_KEY"]            # NBA's own key
MONGO_URI = os.environ["MONGO_URI"]
CRON_SECRET = os.getenv("CRON_SECRET", "")
MONTHLY_BUDGET = int(os.getenv("MONTHLY_BUDGET", "500"))   # your plan's credits / month
SETTLE_RESERVE = int(os.getenv("SETTLE_RESERVE", "40"))    # credits kept for /scores
QUOTA_RESET_DAY = int(os.getenv("QUOTA_RESET_DAY", "1"))    # day of month your Odds API quota resets (see their dashboard)
ALLOW_ORIGIN = os.getenv("ALLOW_ORIGIN", "*")
ENABLE_SCHEDULER = os.getenv("ENABLE_SCHEDULER", "1") == "1"

BASE = "https://api.the-odds-api.com/v4/sports/basketball_nba"
MARKETS = "spreads,totals"
POLL_COST = 2                 # markets x 1 bookmaker group
SETTLE_VERSION = 1
WINDOW_POLL_MIN = int(os.getenv("WINDOW_POLL_MIN", "15"))   # poll cadence while a lock window is active
# Orders are placed at physical stores in Taiwan and must be in before 22:30 Taiwan time (= 14:30 UTC, DST-proof).
# So picks are decided in a window ending at LOCK_DEADLINE_UTC, hours before tip-off, not near tip-off.
LOCK_DEADLINE_UTC = os.getenv("LOCK_DEADLINE_UTC", "14:15")   # 22:15 Taiwan: leaves ~15 min to place the order
LOCK_LEAD_MIN = int(os.getenv("LOCK_LEAD_MIN", "60"))         # decision window = deadline-60min .. deadline
DECISION_POLL_MIN = int(os.getenv("DECISION_POLL_MIN", "15"))      # 15 fits a 500-credit plan; use 10 on a bigger plan
OPEN_HUNT_START_UTC = os.getenv("OPEN_HUNT_START_UTC", "05:30")   # 13:30 Taiwan: when the next slate's lines are expected to appear
OPEN_HUNT_MIN = int(os.getenv("OPEN_HUNT_MIN", "0"))           # hunt for 2.5h ...
OPEN_POLL_MIN = int(os.getenv("OPEN_POLL_MIN", "30"))            # ... polling every 30 min until the lines show up
BASELINE_POLL_MIN = int(os.getenv("BASELINE_POLL_MIN", "240"))   # morning polls that record tonight's opening lines
CLOSE_LEAD_MIN, CLOSE_POLL_MIN = 25, 20                       # closing-line snapshots (for CLV) just before tip-off
STEAM = {"spread": 1.0, "total": 1.5}      # initial thresholds (points vs opening)
MIN_N = 30
BREAKEVEN = 0.524

log = logging.getLogger("nba")
logging.basicConfig(level=logging.INFO)
db = MongoClient(MONGO_URI, tz_aware=True)["nba_tracker"]
events, snaps, picks, diag, meta, plog = db.events, db.snaps, db.picks, db.diag, db.meta, db.polls
results = db.results            # final scores of EVERY completed game (not only picked ones)
plog.create_index("ts", expireAfterSeconds=14 * 86400)
snaps.create_index([("event_id", ASCENDING), ("ts", ASCENDING)])
snaps.create_index("ts", expireAfterSeconds=60 * 86400)     # keep M0 small
picks.create_index([("event_id", ASCENDING), ("market", ASCENDING)], unique=True)
diag.create_index([("event_id", ASCENDING), ("market", ASCENDING)], unique=True)

app = FastAPI(title="NBA Pinnacle Tracker")
app.add_middleware(CORSMiddleware, allow_origins=[ALLOW_ORIGIN], allow_methods=["*"], allow_headers=["*"])


def now():
    return datetime.now(timezone.utc)


def clean(e):
    """Error text safe to store/expose: never leak the Odds API key."""
    return re.sub(r"apiKey=[^&\s'\"]*", "apiKey=***", str(e))[:300]


def log_poll(action, **kw):
    try:
        plog.insert_one({"ts": now(), "action": action, **kw})
    except Exception:
        pass


# ---------- credits ----------
def meta_get(k, d=None):
    r = meta.find_one({"_id": k})
    return r["v"] if r else d


def meta_set(k, v):
    meta.update_one({"_id": k}, {"$set": {"v": v}}, upsert=True)


def note_credits(resp):
    rem = resp.headers.get("x-requests-remaining")
    if rem is not None:
        meta_set("remaining", float(rem))
        meta_set("remaining_ts", time.time())


def days_to_reset():
    t = now()
    d = min(max(QUOTA_RESET_DAY, 1), 28)
    nxt = t.replace(day=d, hour=0, minute=0, second=0, microsecond=0)
    if nxt <= t:
        nxt = (nxt.replace(day=1) + timedelta(days=32)).replace(day=d)
    return max((nxt - t).total_seconds() / 86400, 1)


def refresh_quota():
    """Read the current quota from response headers of an endpoint that (per The Odds API docs) costs no credits.
    Keeps 'remaining' correct after a key or plan change instead of trusting a stale number."""
    try:
        r = requests.get("https://api.the-odds-api.com/v4/sports/", params={"apiKey": API_KEY}, timeout=15)
        note_credits(r)
        return r.status_code
    except Exception as e:
        log_poll("error", kind="quota", error=clean(e))
        return None


def daily_allowance():
    remaining = meta_get("remaining", MONTHLY_BUDGET)
    return max(remaining - SETTLE_RESERVE, 0) / days_to_reset()


def day_key():
    # budget "day" starts when the decision window opens, so the highest-priority polls get a fresh budget first
    h, m = LOCK_DEADLINE_UTC.split(":")
    start = int(h) * 60 + int(m) - LOCK_LEAD_MIN
    return "spent_" + (now() - timedelta(minutes=start)).strftime("%Y%m%d")


def _window_str():
    h, m = LOCK_DEADLINE_UTC.split(":")
    start = int(h) * 60 + int(m) - LOCK_LEAD_MIN
    return f"{start // 60:02d}:{start % 60:02d}-{LOCK_DEADLINE_UTC}"


SHARE = {"decision": 0.50, "open": 0.15, "baseline": 0.20, "close": 0.15}   # split of the daily allowance; kinds never starve each other


FLOOR_SHARE = {"decision": 0.60, "close": 0.20, "baseline": 0.15}   # guaranteed daily minimum, as a share of MONTHLY_BUDGET/30


def kind_cap(kind):
    env = float(os.getenv("CAP_" + kind.upper(), "0") or 0)
    floor = MONTHLY_BUDGET / 30 * FLOOR_SHARE.get(kind, 0)
    return env or max(daily_allowance() * 1.3 * SHARE.get(kind, 0.1), floor)


def can_spend(kind):
    key = f"{day_key()}_{kind}"
    reserve = 10 if kind == "decision" else SETTLE_RESERVE        # the decision window may dig deeper into the reserve
    stale = time.time() - meta_get("remaining_ts", 0) > 12 * 3600      # no recent quota reading (new key/plan?): let a poll through so the header refreshes it
    ok = meta_get(key, 0) + POLL_COST <= kind_cap(kind) and (stale or meta_get("remaining", MONTHLY_BUDGET) - POLL_COST > reserve)
    return ok, key


# ---------- odds ----------
def parse_event(ev):
    bk = next((b for b in ev.get("bookmakers", []) if b["key"] == "pinnacle"), None)
    if not bk:
        return None
    out = {"spread": None, "spread_price": None, "spread_price_away": None, "total": None, "over_price": None, "under_price": None}
    for m in bk["markets"]:
        if m["key"] == "spreads":
            o = next((x for x in m["outcomes"] if x["name"] == ev["home_team"]), None)
            if o:
                out["spread"], out["spread_price"] = o["point"], o["price"]
            a = next((x for x in m["outcomes"] if x["name"] == ev["away_team"]), None)
            if a:
                out["spread_price_away"] = a["price"]
        elif m["key"] == "totals":
            for o in m["outcomes"]:
                if o["name"] == "Over":
                    out["total"], out["over_price"] = o["point"], o["price"]
                elif o["name"] == "Under":
                    out["under_price"] = o["price"]
    return out if out["spread"] is not None or out["total"] is not None else None


def poll_odds():
    r = requests.get(BASE + "/odds", timeout=20, params={
        "apiKey": API_KEY, "bookmakers": "pinnacle", "markets": MARKETS, "oddsFormat": "decimal"})
    note_credits(r)
    if r.status_code != 200:
        raise RuntimeError(f"odds api {r.status_code}: {r.text[:200]}")
    t, n = now(), 0
    for ev in r.json():
        commence = datetime.fromisoformat(ev["commence_time"].replace("Z", "+00:00"))
        if commence <= t:                 # never store live / post-tip odds
            continue
        s = parse_event(ev)
        if not s:
            continue
        s.update({"event_id": ev["id"], "ts": t})
        snaps.insert_one(dict(s))
        events.update_one({"_id": ev["id"]}, {
            "$setOnInsert": {"open_spread": s["spread"], "open_total": s["total"], "open_ts": t},
            "$set": {"home": ev["home_team"], "away": ev["away_team"], "commence": commence}}, upsert=True)
        evd = events.find_one({"_id": ev["id"]})
        try_lock(evd, s, t)
        n += 1
    return n


# ---------- picks ----------
def signal(evd, s):
    """Return {market: (side, line, price, delta)} following the move."""
    res = {}
    if s["spread"] is not None and evd.get("open_spread") is not None:
        d = s["spread"] - evd["open_spread"]
        if abs(d) >= STEAM["spread"]:      # home line more negative = money on home
            res["spread"] = ("home" if d < 0 else "away", s["spread"], s["spread_price"], d)
    if s["total"] is not None and evd.get("open_total") is not None:
        d = s["total"] - evd["open_total"]
        if abs(d) >= STEAM["total"]:
            res["total"] = ("over" if d > 0 else "under", s["total"],
                            s["over_price"] if d > 0 else s["under_price"], d)
    return res


def set_diag(eid, market, outcome):
    diag.update_one({"event_id": eid, "market": market},
                    {"$set": {"outcome": outcome, "ts": now()}}, upsert=True)


def _dl():
    h, m = LOCK_DEADLINE_UTC.split(":")
    return int(h), int(m)


def deadline_before(c):
    """The decision deadline that applies to a game tipping at c: the latest deadline before tip-off."""
    h, m = _dl()
    dl = c.replace(hour=h, minute=m, second=0, microsecond=0)
    return dl - timedelta(days=1) if dl >= c else dl


def try_lock(evd, s, t):
    c = evd["commence"]
    if t >= c:
        return
    dl = deadline_before(c)
    start = dl - timedelta(minutes=LOCK_LEAD_MIN)
    in_win = start <= t <= dl
    sig = signal(evd, s) if in_win else {}
    for market in ("spread", "total"):
        if picks.find_one({"event_id": evd["_id"], "market": market}):
            continue
        if in_win and market in sig:
            side, line, price, d = sig[market]
            picks.insert_one({
                "event_id": evd["_id"], "market": market, "side": side, "line_at_pick": line,
                "price_at_pick": price, "open_line": evd["open_spread" if market == "spread" else "open_total"],
                "delta": d, "locked_at": t, "deadline": dl, "commence": c, "home": evd["home"],
                "away": evd["away"], "settled": False, "settle_version": SETTLE_VERSION})
            set_diag(evd["_id"], market, "locked")
        elif t > dl:       # deadline passed without a lock: either no signal, or we never polled inside the window
            had = snaps.count_documents({"event_id": evd["_id"], "ts": {"$gte": start, "$lte": dl}})
            set_diag(evd["_id"], market, "no_signal" if had else "missed_window")


# ---------- settlement ----------
def diff(market, side, line, hs, as_):
    if market == "spread":
        return hs + line - as_ if side == "home" else as_ - line - hs
    tot = hs + as_
    return tot - line if side == "over" else line - tot


def res(x):
    return "push" if x == 0 else ("win" if x > 0 else "loss")


def clv(market, side, line, close):
    if close is None:
        return None
    return (line - close) if side in ("home", "under") else (close - line)


def settle():
    t = now()
    open_picks = list(picks.find({"settled": False, "commence": {"$lt": t - timedelta(hours=4)}}))
    have = {r["_id"] for r in results.find({}, {"_id": 1})}
    unsynced = any(e["_id"] not in have for e in events.find(
        {"commence": {"$lt": t - timedelta(hours=4), "$gt": t - timedelta(days=3)}}, {"_id": 1}))
    need = unsynced and time.time() - meta_get("last_results_ts", 0) > 20 * 3600     # results-only sync: ~1 call (2 credits) a day
    if not open_picks and not need:
        return 0
    r = requests.get(BASE + "/scores", timeout=20, params={"apiKey": API_KEY, "daysFrom": 3})
    note_credits(r)
    if r.status_code != 200:
        raise RuntimeError(f"odds api scores {r.status_code}: {r.text[:200]}")
    done = {e["id"]: e for e in r.json() if e.get("completed") and e.get("scores")}
    meta_set("last_results_ts", time.time())
    for eid, e in done.items():
        sc = {x["name"]: float(x["score"]) for x in e["scores"]}
        if e["home_team"] in sc and e["away_team"] in sc:
            results.update_one({"_id": eid}, {"$set": {"home_score": sc[e["home_team"]], "away_score": sc[e["away_team"]], "ts": t}}, upsert=True)
    n = 0
    for p in open_picks:
        e = done.get(p["event_id"])
        if not e:
            continue
        sc = {x["name"]: float(x["score"]) for x in e["scores"]}
        hs, as_ = sc.get(e["home_team"]), sc.get(e["away_team"])
        if hs is None or as_ is None:
            continue
        close = snaps.find_one({"event_id": p["event_id"], "ts": {"$lt": p["commence"]}}, sort=[("ts", DESCENDING)])
        close_line = close["spread" if p["market"] == "spread" else "total"] if close else None
        m, sd = p["market"], p["side"]
        picks.update_one({"_id": p["_id"]}, {"$set": {
            "settled": True, "home_score": hs, "away_score": as_, "close_line": close_line,
            "result": res(diff(m, sd, p["line_at_pick"], hs, as_)),                 # official
            "result_vs_open": res(diff(m, sd, p["open_line"], hs, as_)) if p["open_line"] is not None else None,
            "result_vs_close": res(diff(m, sd, close_line, hs, as_)) if close_line is not None else None,
            "clv_pts": clv(m, sd, p["line_at_pick"], close_line)}})
        n += 1
    return n


# ---------- stats ----------
def wilson_lb(w, n, z=1.96):
    if n == 0:
        return 0.0
    p = w / n
    return (p + z * z / (2 * n) - z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n))) / (1 + z * z / n)


def bucket(rows):
    w = sum(r["result"] == "win" for r in rows)
    l = sum(r["result"] == "loss" for r in rows)
    pu = sum(r["result"] == "push" for r in rows)
    n = w + l
    cl = [r["clv_pts"] for r in rows if r.get("clv_pts") is not None]
    mean = sum(cl) / len(cl) if cl else None
    sd = math.sqrt(sum((c - mean) ** 2 for c in cl) / (len(cl) - 1)) if len(cl) > 1 else None
    se = sd / math.sqrt(len(cl)) if sd else None
    lb = wilson_lb(w, n)
    return {"n": n, "wins": w, "losses": l, "pushes": pu,
            "win_rate": round(w / n, 3) if n else None, "wilson_lb": round(lb, 3),
            "edge_claim": bool(n >= MIN_N and lb > BREAKEVEN),
            "avg_clv_pts": round(sum(cl) / len(cl), 2) if cl else None,
            "clv_positive_rate": round(sum(c > 0 for c in cl) / len(cl), 3) if cl else None,
            "clv_sd": round(sd, 2) if sd else None, "clv_se": round(se, 2) if se else None,
            "clv_t": round(mean / se, 2) if se else None}


# ---------- scheduler ----------
def due_interval():
    t = now()
    h, m = _dl()
    dl = t.replace(hour=h, minute=m, second=0, microsecond=0)
    start = dl - timedelta(minutes=LOCK_LEAD_MIN)
    if start <= t <= dl:
        return DECISION_POLL_MIN, "decision"
    if events.count_documents({"commence": {"$gt": t, "$lte": t + timedelta(minutes=CLOSE_LEAD_MIN)}}):
        return CLOSE_POLL_MIN, "close"
    oh, om = OPEN_HUNT_START_UTC.split(":")
    o0 = t.replace(hour=int(oh), minute=int(om), second=0, microsecond=0)
    if o0 <= t < o0 + timedelta(minutes=OPEN_HUNT_MIN):
        return OPEN_POLL_MIN, "open"
    if dl - timedelta(hours=11) <= t < start:        # ~TW 10:15-21:15: record tonight's opening lines hours before the decision window
        return BASELINE_POLL_MIN, "baseline"
    return 10 ** 6, "idle"                           # nothing useful to fetch: save credits


def tick():
    """One scheduling decision. State lives in Mongo, so it survives Render sleeping; safe to call as often as you like."""
    interval, kind = due_interval()
    since = (time.time() - meta_get("last_poll_ts", 0)) / 60
    if since < interval - 1:   # 1 min tolerance: external cron ticks are never exactly on time
        return {"action": "wait", "kind": kind, "next_in_min": round(interval - since, 1)}
    if time.time() - meta_get("remaining_ts", 0) > 6 * 3600:
        refresh_quota()
    ok, key = can_spend(kind)
    if not ok and time.time() - meta_get("remaining_ts", 0) > 1800:
        refresh_quota()
        ok, key = can_spend(kind)
    meta_set("last_poll_ts", time.time())
    if not ok:
        meta_set("skip_streak", meta_get("skip_streak", 0) + 1)
        log_poll("skipped_budget", kind=kind, remaining=meta_get("remaining"), allowance=round(daily_allowance(), 1))
        return {"action": "skipped_budget", "kind": kind}
    try:
        n = poll_odds()
    except Exception as e:
        meta_set("last_poll_ts", time.time() - max(interval - 5, 0) * 60)   # retry in ~5 min, not a full interval
        meta_set("consec_err", meta_get("consec_err", 0) + 1)
        meta_set("last_err", clean(e))
        log_poll("error", kind=kind, error=clean(e))
        log.error("poll failed: %s", clean(e))
        return {"action": "error", "kind": kind, "error": clean(e)}
    meta_set(key, meta_get(key, 0) + POLL_COST)
    meta_set("consec_err", 0)
    meta_set("skip_streak", 0)
    meta_set("last_ok_ts", time.time())
    log_poll("polled", kind=kind, snapshots=n, remaining=meta_get("remaining"))
    return {"action": "polled", "kind": kind, "snapshots": n}


def tick_all():
    out = tick()
    if time.time() - meta_get("last_settle_ts", 0) >= 3 * 3600:
        meta_set("last_settle_ts", time.time())
        try:
            out["settled"] = settle()
        except Exception as e:
            log_poll("error", kind="settle", error=clean(e))
            out["settle_error"] = clean(e)
    return out


def scheduler():
    while True:
        try:
            tick_all()
        except Exception as e:
            log.error("scheduler error: %s", clean(e))
            log_poll("error", error=clean(e))
        time.sleep(60)


@app.on_event("startup")
def _start():
    oos_start()
    log_poll("startup")
    if ENABLE_SCHEDULER:
        threading.Thread(target=scheduler, daemon=True).start()


# ---------- routes ----------
@app.api_route("/", methods=["GET", "HEAD"])
def root():
    return {"ok": True, "service": "nba-pinnacle-tracker", "version": "3.1", "settle_version": SETTLE_VERSION}


@app.get("/games")
def games():
    out = []
    for e in events.find({"commence": {"$gt": now() - timedelta(hours=1)}}).sort("commence", 1):
        last = snaps.find_one({"event_id": e["_id"]}, sort=[("ts", DESCENDING)], projection={"_id": 0})
        pk = list(picks.find({"event_id": e["_id"]}, {"_id": 0}))
        out.append({"id": e["_id"], "home": e["home"], "away": e["away"], "commence": e["commence"],
                    "open_spread": e.get("open_spread"), "open_total": e.get("open_total"),
                    "latest": last, "n_snaps": snaps.count_documents({"event_id": e["_id"]}), "picks": pk})
    return out


@app.get("/game/{eid}")
def game(eid: str):
    return list(snaps.find({"event_id": eid}, {"_id": 0}).sort("ts", 1))


@app.get("/picks")
def get_picks(limit: int = 100):
    return list(picks.find({}, {"_id": 0}).sort("locked_at", -1).limit(limit))


@app.get("/stats")
def stats():
    rows = list(picks.find({"settled": True, "settle_version": SETTLE_VERSION}))
    out = {"settle_version": SETTLE_VERSION, "min_n": MIN_N, "breakeven": BREAKEVEN,
           "pending": picks.count_documents({"settled": False}), "all": bucket(rows)}
    for m in ("spread", "total"):
        out[m] = bucket([r for r in rows if r["market"] == m])
        for sd in {r["side"] for r in rows if r["market"] == m}:
            out[f"{m}_{sd}"] = bucket([r for r in rows if r["market"] == m and r["side"] == sd])
    # diagnostics only (not graded edge): same picks vs open / close
    out["diagnostic_vs_close"] = bucket([{**r, "result": r.get("result_vs_close") or "push"} for r in rows])
    return out


def _group(rows, fn):
    g = {}
    for r in rows:
        g.setdefault(fn(r), []).append(r)
    return {k: bucket(v) for k, v in sorted(g.items())}


def _dsize(r):
    d = abs(r.get("delta") or 0)
    c = [1.0, 1.5, 2.0] if r["market"] == "spread" else [1.5, 2.5, 3.5]
    lab = f"{c[0]}-{c[1]}" if d < c[1] else f"{c[1]}-{c[2]}" if d < c[2] else f"{c[2]}+"
    return f'{r["market"]}:{lab}'


def _mins(r):
    h = (r["commence"] - r["locked_at"]).total_seconds() / 3600
    return "<10h" if h < 10 else "10-12h" if h < 12 else "12h+"


def _line(r):
    x = abs(r["line_at_pick"])
    if r["market"] == "spread":
        return "spread:" + ("<3" if x < 3 else "3-7" if x < 7 else "7+")
    return "total:" + ("<220" if x < 220 else "220-230" if x < 230 else "230+")


def oos_start():
    """Start of the out-of-sample window for the post-hoc 'fade the move' hypothesis. Fixed once (first deploy of v2.7) so it cannot drift."""
    v = os.getenv("OOS_START_UTC")
    if v:
        return datetime.fromisoformat(v)
    ts = meta_get("oos_start_ts")
    if not ts:
        ts = time.time()
        meta_set("oos_start_ts", ts)
    return datetime.fromtimestamp(ts, timezone.utc)


@app.get("/calibration")
def calibration():
    """Weekly calibration report (paste this JSON into a conversation). Expanding window since the first honest pick."""
    rows = list(picks.find({"settled": True, "settle_version": SETTLE_VERSION}, {"_id": 0}))
    first = picks.find_one({}, sort=[("locked_at", ASCENDING)])
    dims = {
        "by_market": lambda r: r["market"],
        "by_market_side": lambda r: f'{r["market"]}_{r["side"]}',
        "by_delta_size": _dsize,
        "by_hours_before_tip": _mins,
        "by_line_range": _line,
    }
    out = {
        "generated_at": now().isoformat(),
        "window": "expanding since first pick",
        "since": first["locked_at"].isoformat() if first else None,
        "settle_version": SETTLE_VERSION,
        "legacy_excluded": picks.count_documents({"settled": True, "settle_version": {"$ne": SETTLE_VERSION}}),
        "sample_size": len(rows),
        "pending": picks.count_documents({"settled": False}),
        "min_n": MIN_N,
        "breakeven": BREAKEVEN,
        "thresholds": {"steam_points": STEAM, "lock_deadline_utc": LOCK_DEADLINE_UTC, "lock_lead_min": LOCK_LEAD_MIN},
        "overall": bucket(rows),
        "diagnostic_vs_open": bucket([{**r, "result": r.get("result_vs_open") or "push"} for r in rows]),
        "diagnostic_vs_close": bucket([{**r, "result": r.get("result_vs_close") or "push"} for r in rows]),
    }
    n_buckets = 0
    for name, fn in dims.items():
        out[name] = _group(rows, fn)
        n_buckets += len(out[name])
    out["buckets_tested"] = n_buckets
    out["edge_buckets"] = [f"{d}:{k}" for d in dims for k, v in out[d].items() if v["edge_claim"]]
    out["insufficient_buckets"] = sum(1 for d in dims for v in out[d].values() if v["n"] < MIN_N)
    out["notes"] = [
        "edge_claim needs n>=min_n and Wilson 95% lower bound > breakeven; with this many buckets, expect false positives",
        "do not retune thresholds on buckets with n<min_n; prefer avg_clv_pts as the faster-converging signal",
        "diagnostic_vs_open / vs_close are NOT the official result; official result is graded at line_at_pick",
    ]
    st = oos_start()
    oos = [r for r in rows if r["locked_at"] >= st]

    def _fl(w_, l_):
        lo, hi = _wilson_ci(w_, w_ + l_)
        return {"wins": w_, "losses": l_, "win_rate": round(w_ / (w_ + l_), 3) if w_ + l_ else None, "wilson_95": [lo, hi]}

    def _side(rs):
        w = sum(r["result"] == "win" for r in rs)
        l = sum(r["result"] == "loss" for r in rs)
        return {"n": w + l, "pushes": len(rs) - w - l, "follow": _fl(w, l), "fade": _fl(l, w)}

    out["out_of_sample"] = {
        "since_utc": st.isoformat(),
        "note": "'fade' = the opposite side at the same line. It was suggested by the first ~26 spread picks (post-hoc), so only picks locked after since_utc are a fair test. Needs ~40+ spread picks; fade must beat 52.4% (Pinnacle) or ~57% (Taiwan lottery odds) to matter.",
        "all": _side(oos), "spread": _side([r for r in oos if r["market"] == "spread"]),
        "total": _side([r for r in oos if r["market"] == "total"])}
    out["lock_funnel"] = {k: diag.count_documents({"outcome": k}) for k in ("locked", "no_signal", "missed_window")}
    return out


def _mean_se(v):
    n = len(v)
    if n < 2:
        return (v[0] if v else None), None, None
    m = sum(v) / n
    sd = math.sqrt(sum((x - m) ** 2 for x in v) / (n - 1))
    se = sd / math.sqrt(n) if sd else None
    return m, se, (m / se if se else None)


def _wilson_ci(w, n, z=1.96):
    if n == 0:
        return None, None
    p = w / n
    c = (p + z * z / (2 * n)) / (1 + z * z / n)
    m = z * math.sqrt(p * (1 - p) / n + z * z / (4 * n * n)) / (1 + z * z / n)
    return round(c - m, 3), round(c + m, 3)


@app.get("/analysis/momentum")
def momentum(days: int = 30, max_gap_min: int = 90):
    """Uses EVERY game (not just the few that crossed the pick threshold).
    m1 = move from first-seen line to the decision-time line; m2 = move from decision to the last pre-tip line.
    If early moves persist, m1 and m2 share a sign (CLV > 0). Also grades 'follow m1 at the decision line' where scores exist."""
    t = now()
    since = t - timedelta(days=days)
    scores = {r["_id"]: (r["home_score"], r["away_score"]) for r in results.find({})}
    for p in picks.find({"settled": True}, {"event_id": 1, "home_score": 1, "away_score": 1, "_id": 0}):
        scores.setdefault(p["event_id"], (p["home_score"], p["away_score"]))
    obs = {"spread": [], "total": []}
    used = skipped = 0
    for e in events.find({"commence": {"$gte": since, "$lt": t}}):
        c = e["commence"]
        dl = deadline_before(c)
        ss = list(snaps.find({"event_id": e["_id"]}, {"_id": 0}).sort("ts", 1))
        pre = [x for x in ss if x["ts"] <= dl]
        post = [x for x in ss if dl < x["ts"] < c]
        if len(ss) < 3 or not pre or not post or (dl - pre[-1]["ts"]).total_seconds() > max_gap_min * 60 \
                or (c - post[-1]["ts"]).total_seconds() > max_gap_min * 60:
            skipped += 1
            continue
        used += 1
        op, dec, cl = ss[0], pre[-1], post[-1]
        for mk in ("spread", "total"):
            a, d, z = op.get(mk), dec.get(mk), cl.get(mk)
            if None in (a, d, z):
                continue
            obs[mk].append({"m1": d - a, "m2": z - d, "line": d, "eid": e["_id"]})
    TH = {"spread": [0.5, 1.0, 1.5, 2.0], "total": [0.5, 1.0, 1.5, 2.5]}
    out = {"generated_at": t.isoformat(), "games_used": used, "games_skipped_no_decision_or_close_snapshot": skipped,
           "max_gap_min": max_gap_min, "results_known_for_games": len(scores)}
    for mk, rows in obs.items():
        res_mk = {"n_all": len(rows)}
        if len(rows) > 2:
            x = [r["m1"] for r in rows]; y = [r["m2"] for r in rows]
            mx, my = sum(x) / len(x), sum(y) / len(y)
            sxx = sum((a - mx) ** 2 for a in x); syy = sum((b - my) ** 2 for b in y)
            sxy = sum((a - mx) * (b - my) for a, b in zip(x, y))
            r_ = sxy / math.sqrt(sxx * syy) if sxx and syy else None
            res_mk["corr_m1_m2"] = round(r_, 3) if r_ is not None else None
            res_mk["corr_t"] = round(r_ * math.sqrt((len(x) - 2) / (1 - r_ ** 2)), 2) if r_ is not None and abs(r_) < 1 else None
        by = {}
        for th in TH[mk]:
            sel = [r for r in rows if abs(r["m1"]) >= th]
            clv = [r["m2"] * (1 if r["m1"] > 0 else -1) for r in sel]
            m, se, tt = _mean_se(clv)
            w = l = pu = 0
            for r in sel:
                sc = scores.get(r["eid"])
                if not sc:
                    continue
                side = ("home" if r["m1"] < 0 else "away") if mk == "spread" else ("over" if r["m1"] > 0 else "under")
                g = res(diff(mk, side, r["line"], sc[0], sc[1]))
                w += g == "win"; l += g == "loss"; pu += g == "push"
            lo, hi = _wilson_ci(w, w + l)
            by[f">={th}"] = {"n": len(sel), "avg_clv": round(m, 2) if m is not None else None,
                             "clv_se": round(se, 2) if se else None, "clv_t": round(tt, 2) if tt else None,
                             "clv_positive_rate": round(sum(c > 0 for c in clv) / len(clv), 3) if clv else None,
                             "hit": {"graded": w + l + pu, "wins": w, "losses": l, "pushes": pu,
                                     "win_rate": round(w / (w + l), 3) if w + l else None, "wilson_95": [lo, hi]}}
        res_mk["by_move_threshold"] = by
        out[mk] = res_mk
    out["notes"] = ["m1 = decision_line - first_seen_line, m2 = last_pre_tip_line - decision_line (home line for spread, total line for total)",
                    "clv = m2 * sign(m1): positive means the line kept moving in the direction of the early move",
                    "hit = following the early move at the decision-time line; breakeven 52.4% at -110, higher at Taiwan-lottery prices",
                    "thresholds are exploratory (4 per market): trust corr_t first, treat the table as descriptive"]
    return out


@app.get("/diagnostics/spread_audit")
def spread_audit(limit: int = 30, market: str = "spread"):
    """Recompute every settled pick from its stored fields and check pick direction against the move; shows the raw scores so you can eyeball them."""
    rows, bad = [], 0
    for p in picks.find({"settled": True, "market": market}).sort("commence", -1).limit(limit):
        hs, as_ = p.get("home_score"), p.get("away_score")
        if hs is None or as_ is None:
            continue
        again = res(diff(p["market"], p["side"], p["line_at_pick"], hs, as_))
        want = ("home" if p["delta"] < 0 else "away") if market == "spread" else ("over" if p["delta"] > 0 else "under")
        ok_dir, ok_res = p["side"] == want, again == p.get("result")
        bad += (not ok_dir) + (not ok_res)
        rows.append(f'{(p["commence"] + timedelta(hours=8)).strftime("%m-%d %H:%M")} TW | {p["away"]} @ {p["home"]} | bet {p["side"]} line {p["line_at_pick"]} '
                    f'(open {p["open_line"]}, close {p.get("close_line")}) | final away {as_:.0f} - home {hs:.0f} (home margin {hs - as_:+.0f}, total {hs + as_:.0f}) '
                    f'| recorded {p.get("result")} / recomputed {again} | direction_ok {ok_dir}')
    return {"checked": len(rows), "inconsistencies": bad, "rows": rows}


@app.get("/diagnostics/line_bias")
def line_bias(days: int = 30, max_gap_min: int = 180):
    """Are the stored lines calibrated against real results? For EVERY game with a final score:
    spread: home_margin + home_line (>0 means the home side covered); total: points - total_line (>0 means over).
    If the lines are sound the mean is near 0 (standard error about 12/sqrt(n) for spreads, 18/sqrt(n) for totals).
    Split by games that did / did not become picks, to separate 'bad line data' from 'bad pick selection'."""
    t = now()
    since = t - timedelta(days=days)
    scores = {r["_id"]: (r["home_score"], r["away_score"]) for r in results.find({})}
    picked = set()
    for p in picks.find({}, {"event_id": 1, "market": 1, "home_score": 1, "away_score": 1, "_id": 0}):
        picked.add((p["event_id"], p["market"]))
        if p.get("home_score") is not None:
            scores.setdefault(p["event_id"], (p["home_score"], p["away_score"]))
    rows = {"spread": [], "total": []}
    for e in events.find({"commence": {"$gte": since, "$lt": t}}):
        sc = scores.get(e["_id"])
        if not sc:
            continue
        c = e["commence"]
        dl = deadline_before(c)
        ss = list(snaps.find({"event_id": e["_id"]}, {"_id": 0}).sort("ts", 1))
        pre = [x for x in ss if x["ts"] <= dl]
        post = [x for x in ss if dl < x["ts"] < c]
        if not pre:
            continue
        dec = pre[-1]
        cl = post[-1] if post and (c - post[-1]["ts"]).total_seconds() <= max_gap_min * 60 else None
        hm, tp = sc[0] - sc[1], sc[0] + sc[1]
        for mk in ("spread", "total"):
            if dec.get(mk) is None:
                continue
            val = (lambda L: hm + L) if mk == "spread" else (lambda L: tp - L)
            rows[mk].append({"first": val(ss[0][mk]) if ss[0].get(mk) is not None else None,
                             "decision": val(dec[mk]),
                             "close": val(cl[mk]) if cl and cl.get(mk) is not None else None,
                             "picked": (e["_id"], mk) in picked})
    out = {"days": days, "max_gap_min": max_gap_min, "games_with_scores": len({r for rr in rows.values() for r in range(0)}) or len(rows["spread"])}
    for mk, rr in rows.items():
        o = {}
        for when in ("first", "decision", "close"):
            for grp, f in (("all", lambda r: True), ("picked", lambda r: r["picked"]), ("not_picked", lambda r: not r["picked"])):
                v = [r[when] for r in rr if r[when] is not None and f(r)]
                m, se, tt = _mean_se(v)
                dec_ = [x for x in v if x != 0]
                o[f"{when}/{grp}"] = {"n": len(v), "mean": round(m, 2) if m is not None else None, "se": round(se, 2) if se else None,
                                      "t": round(tt, 2) if tt else None,
                                      "cover_rate": round(sum(x > 0 for x in dec_) / len(dec_), 3) if dec_ else None}
        out[mk] = o
    out["how_to_read"] = ["mean near 0 and |t| < 2: the stored lines agree with real results",
                          "a large negative/positive mean for ALL games means the line data (or the score mapping) is suspect",
                          "a bias only in 'picked' games means the problem is in how picks are selected, not in the data"]
    return out


def _fisher_p(a, b, c, d):
    """Two-sided Fisher exact p-value for [[a,b],[c,d]]."""
    n, r1, c1 = a + b + c + d, a + b, a + c
    pr = lambda x: math.comb(c1, x) * math.comb(n - c1, r1 - x) / math.comb(n, r1)
    po = pr(a)
    return sum(pr(x) for x in range(max(0, r1 - (n - c1)), min(r1, c1) + 1) if pr(x) <= po + 1e-12)


@app.get("/analysis/baselines")
def baselines(days: int = 90):
    """What would trivial rules have scored on the SAME games, graded at the decision-time line?
    If 'always over' or 'always road team' already gets our hit rate, the hit rate comes from the market, not from following moves."""
    t = now()
    since = t - timedelta(days=days)
    scores = {r["_id"]: (r["home_score"], r["away_score"]) for r in results.find({})}
    for p in picks.find({"settled": True}, {"event_id": 1, "home_score": 1, "away_score": 1, "_id": 0}):
        if p.get("home_score") is not None:
            scores.setdefault(p["event_id"], (p["home_score"], p["away_score"]))
    S = {k: [] for k in ("home", "away", "follow_0.5", "follow_1.0", "fade_1.0")}
    T = {k: [] for k in ("over", "under", "follow_0.5", "follow_1.5", "fade_1.5")}
    games = 0
    for e in events.find({"commence": {"$gte": since, "$lt": t}}):
        sc = scores.get(e["_id"])
        if not sc:
            continue
        dl = deadline_before(e["commence"])
        ss = list(snaps.find({"event_id": e["_id"]}, {"_id": 0}).sort("ts", 1))
        pre = [x for x in ss if x["ts"] <= dl]
        if not pre:
            continue
        games += 1
        op, dec = ss[0], pre[-1]
        hm, tp = sc[0] - sc[1], sc[0] + sc[1]
        if dec.get("spread") is not None and op.get("spread") is not None:
            v, mv = hm + dec["spread"], dec["spread"] - op["spread"]        # v > 0: home covered
            S["home"].append(v)
            S["away"].append(-v)
            for th, key in ((0.5, "follow_0.5"), (1.0, "follow_1.0")):
                if abs(mv) >= th:
                    S[key].append(v if mv < 0 else -v)                      # home line more negative = money on home
            if abs(mv) >= 1.0:
                S["fade_1.0"].append(-v if mv < 0 else v)
        if dec.get("total") is not None and op.get("total") is not None:
            v, mv = tp - dec["total"], dec["total"] - op["total"]           # v > 0: over
            T["over"].append(v)
            T["under"].append(-v)
            for th, key in ((0.5, "follow_0.5"), (1.5, "follow_1.5")):
                if abs(mv) >= th:
                    T[key].append(v if mv > 0 else -v)
            if abs(mv) >= 1.5:
                T["fade_1.5"].append(-v if mv > 0 else v)

    def tally(vals):
        w, l = sum(x > 0 for x in vals), sum(x < 0 for x in vals)
        lo, hi = _wilson_ci(w, w + l)
        return {"n": w + l, "wins": w, "losses": l, "win_rate": round(w / (w + l), 3) if w + l else None, "wilson_95": [lo, hi]}
    return {"games_with_scores": games, "days": days,
            "spread": {k: tally(v) for k, v in S.items()}, "total": {k: tally(v) for k, v in T.items()},
            "how_to_read": ["each row is graded at the decision-time line on every game with a final score (pushes dropped)",
                            "compare our follow rows with the trivial rows: if 'over' (or 'away') is as high, the hit rate is market-wide, not skill",
                            "approximation of our picks (picks lock at the first qualifying poll in the window); follow_1.0 / follow_1.5 are the live thresholds"]}


@app.get("/analysis/regime")
def regime(days: int = 90):
    """Why do results swing between weeks? Per week: our follow-the-move record, the share of spread picks that were road teams,
    and how often the HOME side covered across ALL games. If our spread record just mirrors the league-wide home-cover rate,
    the picks are a disguised bet on home/away, not information in the line move."""
    t = now()
    since = t - timedelta(days=days)
    evs = {e["_id"]: e for e in events.find({"commence": {"$gte": since}}, {"open_ts": 1, "commence": 1})}
    scores = {r["_id"]: (r["home_score"], r["away_score"]) for r in results.find({})}
    rows = list(picks.find({"settled": True, "settle_version": SETTLE_VERSION}, {"_id": 0}))
    for p in rows:
        if p.get("home_score") is not None:
            scores.setdefault(p["event_id"], (p["home_score"], p["away_score"]))
    wk = lambda ts: ((ts + timedelta(hours=8)).date() - timedelta(days=(ts + timedelta(hours=8)).date().weekday())).isoformat()
    W = {}
    slot = lambda k: W.setdefault(k, {"sp": [0, 0], "tt": [0, 0], "sp_away": 0, "sp_n": 0, "hc": [0, 0], "win_h": []})
    for r in rows:
        s_ = slot(wk(r["locked_at"]))
        if r["market"] == "spread":
            s_["sp_n"] += 1
            s_["sp_away"] += r["side"] == "away"
            if r["result"] in ("win", "loss"):
                s_["sp"][0 if r["result"] == "win" else 1] += 1
        elif r["result"] in ("win", "loss"):
            s_["tt"][0 if r["result"] == "win" else 1] += 1
        o = (evs.get(r["event_id"]) or {}).get("open_ts")
        if o:
            s_["win_h"].append((r["locked_at"] - o).total_seconds() / 3600)
    for eid, e in evs.items():
        sc = scores.get(eid)
        if not sc or e["commence"] >= t:
            continue
        dl = deadline_before(e["commence"])
        pre = [x for x in snaps.find({"event_id": eid, "ts": {"$lte": dl}}, {"_id": 0, "spread": 1}).sort("ts", 1)]
        if not pre or pre[-1].get("spread") is None:
            continue
        x = (sc[0] - sc[1]) + pre[-1]["spread"]
        if x != 0:
            slot(wk(e["commence"] - timedelta(hours=14)))["hc"][0 if x > 0 else 1] += 1
    out = []
    for k in sorted(W):
        a = W[k]
        f = lambda w, l: {"w_l": f"{w}-{l}", "win_rate": round(w / (w + l), 3) if w + l else None}
        out.append({"week_from_tw": k, "spread_follow": f(*a["sp"]), "spread_picks_away_share": round(a["sp_away"] / a["sp_n"], 2) if a["sp_n"] else None,
                    "total_follow": f(*a["tt"]), "home_covered_all_games": {"games": sum(a["hc"]), "rate": round(a["hc"][0] / sum(a["hc"]), 3) if sum(a["hc"]) else None},
                    "avg_hours_first_seen_to_lock": round(sum(a["win_h"]) / len(a["win_h"]), 1) if a["win_h"] else None})
    st = oos_start()
    pre = [r for r in rows if r["market"] == "spread" and r["locked_at"] < st and r["result"] in ("win", "loss")]
    post = [r for r in rows if r["market"] == "spread" and r["locked_at"] >= st and r["result"] in ("win", "loss")]
    a, b = sum(r["result"] == "win" for r in pre), sum(r["result"] == "loss" for r in pre)
    c, d = sum(r["result"] == "win" for r in post), sum(r["result"] == "loss" for r in post)
    return {"weeks": out,
            "spread_before_vs_after_oos_start": {"before": f"{a}-{b}", "after": f"{c}-{d}",
                                                 "fisher_p_two_sided": round(_fisher_p(a, b, c, d), 5) if min(a + b, c + d) else None},
            "how_to_read": ["if spread win rate moves opposite to home_covered_all_games (and most picks are road teams), the record reflects home/away luck, not the line move",
                            "avg_hours_first_seen_to_lock changing a lot between weeks means the 'move' was measured over different windows (signal definition drifted)"]}


@app.get("/diagnostics/locks")
def diag_locks(days: int = 14):
    since = now() - timedelta(days=days)
    rows = list(diag.find({"ts": {"$gte": since}}))
    c = {}
    for r in rows:
        c[r["outcome"]] = c.get(r["outcome"], 0) + 1
    days_seen = len({r["ts"].strftime("%Y%m%d") for r in rows})
    return {"days": days, "days_with_data": days_seen, "outcomes": c, "total": len(rows)}


@app.get("/budget")
def budget():
    key = day_key()
    return {"decision_window_utc": _window_str(), "decision_poll_min": DECISION_POLL_MIN, "game_day": key, "days_to_reset": round(days_to_reset(), 2), "remaining": meta_get("remaining", MONTHLY_BUDGET), "spent_today": sum(meta_get(f"{key}_{k}", 0) for k in ("decision", "open", "baseline", "close", "manual")), "per_kind_today": {k: meta_get(f"{key}_{k}", 0) for k in ("decision", "open", "baseline", "close", "manual")}, "caps_today": {k: round(kind_cap(k), 1) for k in ("decision", "open", "baseline", "close")},
            "daily_allowance": round(daily_allowance(), 1), "poll_cost": POLL_COST}


@app.get("/diagnostics/polls")
def diag_polls(days: int = 7):
    """Did the crawler actually run? per-day poll log, long gaps, and games that had no snapshot in the lock window."""
    since = now() - timedelta(days=days)
    rows = list(plog.find({"ts": {"$gte": since}}, {"_id": 0}).sort("ts", 1))
    by_day = {}
    for r in rows:
        d = by_day.setdefault(r["ts"].strftime("%m-%d"), {})
        a = r["action"] + (":" + r["kind"] if r.get("kind") else "")
        d[a] = d.get(a, 0) + 1
    polled = [r["ts"] for r in rows if r["action"] in ("polled", "manual")]
    gaps = [{"from": a.isoformat(), "to": b.isoformat(), "minutes": round((b - a).total_seconds() / 60)}
            for a, b in zip(polled, polled[1:]) if (b - a).total_seconds() > 3 * 3600]
    games = []
    for e in events.find({"commence": {"$gte": since, "$lt": now()}}).sort("commence", 1):
        dl = deadline_before(e["commence"])
        w = snaps.count_documents({"event_id": e["_id"], "ts": {
            "$gte": dl - timedelta(minutes=LOCK_LEAD_MIN), "$lte": dl}})
        last = snaps.find_one({"event_id": e["_id"]}, sort=[("ts", DESCENDING)])
        games.append({"game": f'{e["away"]}@{e["home"]}', "tip_utc": e["commence"].isoformat(),
                      "snaps_in_lock_window": w,
                      "last_snap_min_before_tip": round((e["commence"] - last["ts"]).total_seconds() / 60) if last else None})
    lp = meta_get("last_poll_ts", 0)
    errs = [{"ts": r["ts"].isoformat(), "kind": r.get("kind"), "error": clean(r.get("error", ""))}
            for r in plog.find({"action": "error"}, {"_id": 0}).sort("ts", -1).limit(8)]
    return {"recent_errors": errs, "last_poll_utc": datetime.fromtimestamp(lp, timezone.utc).isoformat() if lp else None, "days": days, "poll_log_since": rows[0]["ts"].isoformat() if rows else None,
            "per_day": by_day, "startups": sum(r["action"] == "startup" for r in rows),
            "gaps_over_3h": gaps[-20:], "games_checked": len(games),
            "games_without_window_snaps": [g for g in games if g["snaps_in_lock_window"] == 0][-30:]}


@app.get("/diagnostics/open")
def diag_open(limit: int = 40):
    """When did each game first show up in the feed? 'previous_poll_utc'..'first_seen_utc' brackets the true posting time."""
    polls = sorted(r["ts"] for r in plog.find({"action": {"$in": ["polled", "manual"]}}, {"ts": 1, "_id": 0}))
    out = []
    for e in events.find({}).sort("commence", -1).limit(limit):
        o = e.get("open_ts")
        if not o:
            continue
        prev = max((x for x in polls if x < o), default=None)
        out.append({"game": f'{e["away"]}@{e["home"]}', "tip_tw": (e["commence"] + timedelta(hours=8)).strftime("%m-%d %H:%M"),
                    "first_seen_tw": (o + timedelta(hours=8)).strftime("%m-%d %H:%M"),
                    "hours_before_tip": round((e["commence"] - o).total_seconds() / 3600, 1),
                    "previous_poll_tw": (prev + timedelta(hours=8)).strftime("%m-%d %H:%M") if prev else None,
                    "uncertainty_min": round((o - prev).total_seconds() / 60) if prev else None})
    return out


@app.api_route("/health", methods=["GET", "HEAD"])
def health():
    """Point an uptime monitor here: 503 after 2 consecutive failed polls (e.g. invalid key) OR 4 consecutive budget skips
    with no successful poll in between (silent starvation, e.g. a stale quota reading)."""
    n, sk = meta_get("consec_err", 0), meta_get("skip_streak", 0)
    ts = meta_get("last_ok_ts", 0)
    body = {"ok": n < 2 and sk < 4, "consecutive_errors": n, "consecutive_budget_skips": sk,
            "last_ok_utc": datetime.fromtimestamp(ts, timezone.utc).isoformat() if ts else None,
            "last_error": meta_get("last_err"), "quota_remaining": meta_get("remaining"),
            "quota_reading_age_h": round((time.time() - meta_get("remaining_ts", 0)) / 3600, 1) if meta_get("remaining_ts") else None}
    if not body["ok"]:
        raise HTTPException(503, detail=body)
    return body


@app.api_route("/tick", methods=["GET", "POST"])
def tick_route(key: str = "", x_cron_secret: str = Header(default="")):
    """Call this from an external cron (GitHub Actions). It wakes the service and decides whether to spend credits."""
    if not CRON_SECRET or CRON_SECRET not in (key, x_cron_secret):
        raise HTTPException(403, "forbidden")
    return tick_all()


@app.api_route("/poll", methods=["GET", "POST"])
def manual_poll(key: str = "", x_cron_secret: str = Header(default="")):
    """Forced poll for debugging: open /poll?key=YOUR_CRON_SECRET in a browser; shows the real error if the API call fails."""
    if not CRON_SECRET or CRON_SECRET not in (key, x_cron_secret):
        raise HTTPException(403, "forbidden")
    try:
        n = poll_odds()
    except Exception as e:
        meta_set("consec_err", meta_get("consec_err", 0) + 1)
        meta_set("last_err", clean(e))
        log_poll("error", kind="manual", error=clean(e))
        return {"action": "error", "error": clean(e), "remaining": meta_get("remaining")}
    k = day_key() + "_manual"
    meta_set(k, meta_get(k, 0) + POLL_COST)
    meta_set("last_poll_ts", time.time())
    meta_set("consec_err", 0)
    meta_set("skip_streak", 0)
    meta_set("last_ok_ts", time.time())
    log_poll("manual", snapshots=n, remaining=meta_get("remaining"))
    return {"action": "polled", "snapshots": n, "settled": settle(), "remaining": meta_get("remaining")}
