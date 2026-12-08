"""Smart Dairy Farming - IoT gateway + Bayesian risk engine + alarm engine + Flask dashboard.
Run:  python app.py   ->  http://127.0.0.1:5000
Gateways: HTTP  POST /api/gateway/ingest   |  CSV upload  /api/gateway/csv
          MQTT  (set MQTT_HOST, topic dairy/<COW_ID>/telemetry)  |  built-in ESP32 simulator
"""
import os, io, csv, json, time, random, sqlite3, threading
from collections import deque
from datetime import datetime
from flask import Flask, jsonify, request, send_from_directory
import bayes

BASE = os.path.dirname(os.path.abspath(__file__))
app = Flask(__name__, static_folder=os.path.join(BASE, "static"))
LOCK = threading.RLock()
con = sqlite3.connect(os.path.join(BASE, "dairy.db"), check_same_thread=False)
con.row_factory = sqlite3.Row
con.executescript("""
CREATE TABLE IF NOT EXISTS cows(id TEXT PRIMARY KEY,name TEXT,breed TEXT,parity INT,lactation_day INT,weight_kg REAL,
  pen TEXT,baseline_milk REAL,cfg TEXT DEFAULT '{}',snooze_until REAL DEFAULT 0,created REAL);
CREATE TABLE IF NOT EXISTS readings(id INTEGER PRIMARY KEY AUTOINCREMENT,cow_id TEXT,ts REAL,temp_c REAL,activity REAL,
  rumination REAL,feed_kg REAL,milk_l REAL,env_temp REAL,humidity REAL,feed_s TEXT,temp_s TEXT,health_s TEXT,
  p_red REAL,p_abn REAL,src TEXT);
CREATE INDEX IF NOT EXISTS ix_r ON readings(cow_id,ts);
CREATE TABLE IF NOT EXISTS alerts(id INTEGER PRIMARY KEY AUTOINCREMENT,cow_id TEXT,type TEXT,severity TEXT,message TEXT,
  status TEXT,created REAL,updated REAL,count INT DEFAULT 1,p REAL);
""")


def q(sql, a=()):
    with LOCK:
        return [dict(r) for r in con.execute(sql, a).fetchall()]


def one(sql, a=()):
    r = q(sql, a)
    return r[0] if r else None


def ex(sql, a=()):
    with LOCK:
        c = con.execute(sql, a)
        con.commit()
        return c.lastrowid


DEF = dict(temp_high=39.5, fever=40.5, feed_low=16.0, act_low=40.0, rum_low=380.0, milk_drop=0.20, thi_max=78.0, offline_s=120)
FIELDS = ["temp_c", "activity", "rumination", "feed_kg", "milk_l", "env_temp", "humidity"]
SEV = {"watch": 1, "warning": 2, "critical": 3}
ACTION = {"MILK_RISK": "Review cow, check feed & udder", "FEVER": "Isolate and call veterinarian now",
          "HYPERTHERMIA": "Provide shade/cooling, recheck in 15 min", "TEMP_TREND": "Temperature rising - monitor closely",
          "FEED_LOW": "Inspect feed bunk, ration and water", "MILK_DROP": "Check udder health (mastitis) and milking",
          "HEAT_STRESS": "Fans/sprinklers on", "HEALTH_SYMPTOMS": "Check activity & rumination, examine cow",
          "MULTI_FACTOR": "Veterinary examination required", "SENSOR_OFFLINE": "Check ear tag / ESP32 battery and link"}


def get_cow(cid):
    c = one("select * from cows where id=?", (cid,))
    if c:
        c["cfg"] = {**DEF, **json.loads(c["cfg"] or "{}")}
    return c


def ensure_cow(cid, **kw):
    if not get_cow(cid):
        n = len(q("select id from cows")) + 1
        d = dict(name=kw.get("name") or f"Cow {cid[-3:]}", breed=kw.get("breed", "Holstein Friesian"), parity=random.randint(1, 4),
                 lactation_day=random.randint(40, 220), weight_kg=random.randint(520, 640), pen=f"Pen {1 + n % 3}",
                 baseline_milk=kw.get("baseline_milk", 18.0))
        ex("insert into cows(id,name,breed,parity,lactation_day,weight_kg,pen,baseline_milk,created) values(?,?,?,?,?,?,?,?,?)",
           (cid, d["name"], d["breed"], d["parity"], d["lactation_day"], d["weight_kg"], d["pen"], d["baseline_milk"], time.time()))
    return get_cow(cid)


def thi(t, rh):
    return 0.8 * t + rh / 100 * (t - 14.4) + 46.4


def classify(r, c):
    f = None if r["feed_kg"] is None else ("Low" if r["feed_kg"] < c["feed_low"] else "Normal")
    t = None if r["temp_c"] is None else ("High" if r["temp_c"] >= c["temp_high"] else "Normal")
    h = None
    if r["activity"] is not None or r["rumination"] is not None:
        ab = (r["activity"] is not None and r["activity"] < c["act_low"]) or \
             (r["rumination"] is not None and r["rumination"] < c["rum_low"])
        h = "Abnormal" if ab else "Normal"
    return f, t, h


def risk(f, t, h, milk_red):
    p_ft = bayes.infer("Milk", {"Feed": f, "Temp": t})["Reduced"]
    p_full = bayes.infer("Milk", {"Feed": f, "Temp": t, "Health": h})["Reduced"]
    p_abn = bayes.infer("Health", {"Feed": f, "Milk": "Reduced"})["Abnormal"] if milk_red else None
    return dict(p_ft=p_ft, p_full=p_full, p_red=max(p_ft, p_full), p_abn=p_abn)  # conservative: worst of both


# ---------------------------------------------------------------- alarm engine
def rules(cow, c, r, st, pr, milk_red):
    f, t, h = st
    out, p = [], pr["p_red"]
    if p >= .75: out.append(("MILK_RISK", "critical", f"P(reduced milk) = {p:.0%} (critical)"))
    elif p >= .5: out.append(("MILK_RISK", "warning", f"P(reduced milk) = {p:.0%}"))
    elif p >= .3: out.append(("MILK_RISK", "watch", f"P(reduced milk) = {p:.0%}"))
    T = r["temp_c"]
    if T is not None:
        if T >= c["fever"]: out.append(("FEVER", "critical", f"Body temp {T:.1f} C (fever)"))
        elif t == "High": out.append(("HYPERTHERMIA", "warning", f"Body temp {T:.1f} C >= {c['temp_high']}"))
        hist = q("select temp_c from readings where cow_id=? and temp_c is not null order by ts desc limit 6", (cow["id"],))
        if len(hist) == 6 and hist[0]["temp_c"] - hist[-1]["temp_c"] >= 0.5:
            out.append(("TEMP_TREND", "warning", f"Temp up {hist[0]['temp_c'] - hist[-1]['temp_c']:.1f} C over 6 readings"))
    if f == "Low":
        sev = "critical" if r["feed_kg"] < c["feed_low"] * 0.6 else "warning"
        out.append(("FEED_LOW", sev, f"Feed intake {r['feed_kg']:.1f} kg < {c['feed_low']}"))
    if r["milk_l"] is not None:
        ratio = r["milk_l"] / max(cow["baseline_milk"], .1)
        if ratio < 0.6: out.append(("MILK_DROP", "critical", f"Milk {r['milk_l']:.1f} L = {ratio:.0%} of baseline"))
        elif milk_red: out.append(("MILK_DROP", "warning", f"Milk {r['milk_l']:.1f} L = {ratio:.0%} of baseline"))
    if r["env_temp"] is not None and r["humidity"] is not None and thi(r["env_temp"], r["humidity"]) >= c["thi_max"]:
        out.append(("HEAT_STRESS", "warning", f"THI {thi(r['env_temp'], r['humidity']):.0f} >= {c['thi_max']}"))
    if h == "Abnormal":
        out.append(("HEALTH_SYMPTOMS", "warning", f"Activity {r['activity']}, rumination {r['rumination']} min abnormal"))
    if f == "Low" and t == "High" and h == "Abnormal":
        out.append(("MULTI_FACTOR", "critical", "Low feed + high temp + abnormal health"))
    return out


CLEAR = {}


def apply_alerts(cow, fired, p):
    cid, now = cow["id"], time.time()
    snoozed = cow["snooze_until"] > now
    for typ, sev, msg in fired:
        if snoozed and sev != "critical":
            continue
        msg = f"{msg} -> {ACTION[typ]}"
        row = one("select * from alerts where cow_id=? and type=? and status!='resolved'", (cid, typ))
        CLEAR[(cid, typ)] = 0
        if row:
            esc = SEV[sev] > SEV[row["severity"]]
            ex("update alerts set severity=?,message=?,updated=?,count=count+1,p=?,status=? where id=?",
               (sev, msg, now, p, "open" if esc else row["status"], row["id"]))
        else:
            ex("insert into alerts(cow_id,type,severity,message,status,created,updated,p) values(?,?,?,?,?,?,?,?)",
               (cid, typ, sev, msg, "open", now, now, p))
    types = {f[0] for f in fired}
    for a in q("select * from alerts where cow_id=? and status!='resolved'", (cid,)):
        if a["type"] in types:
            continue
        if a["type"] == "SENSOR_OFFLINE":
            ex("update alerts set status='resolved',updated=? where id=?", (now, a["id"]))
            continue
        k = (cid, a["type"])
        CLEAR[k] = CLEAR.get(k, 0) + 1
        if CLEAR[k] >= 3:  # 3 consecutive clean readings -> auto-resolve (hysteresis)
            ex("update alerts set status='resolved',updated=? where id=?", (now, a["id"]))


# ---------------------------------------------------------------- IoT gateway core
STATS = dict(total=0, rejected=0, last=0, src={}, log=deque(maxlen=40))
WIN = deque(maxlen=3000)


def num(v):
    if v in (None, ""):
        return None
    try:
        return float(v)
    except Exception:
        raise ValueError(f"non-numeric value {v!r}")


def ingest(p, src="http", evaluate=True):
    try:
        cid = str(p.get("cow_id") or "").strip().upper()
        if not cid:
            raise ValueError("cow_id required")
        r = {k: num(p.get(k)) for k in FIELDS}
        if all(v is None for v in r.values()):
            raise ValueError("no sensor fields in payload")
        if r["temp_c"] is not None and not 25 <= r["temp_c"] <= 46:
            raise ValueError("temp_c out of sensor range 25-46")
        ts = num(p.get("ts")) or time.time()
        cow = ensure_cow(cid)
        c = cow["cfg"]
        f, t, h = classify(r, c)
        mr = None if r["milk_l"] is None else r["milk_l"] < cow["baseline_milk"] * (1 - c["milk_drop"])
        pr = risk(f, t, h, mr)
        ex("insert into readings(cow_id,ts,temp_c,activity,rumination,feed_kg,milk_l,env_temp,humidity,feed_s,temp_s,health_s,p_red,p_abn,src)"
           " values(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
           (cid, ts, *[r[k] for k in FIELDS], f, t, h, pr["p_red"], pr["p_abn"], src))
        if evaluate:
            apply_alerts(cow, rules(cow, c, r, (f, t, h), pr, mr), pr["p_red"])
        STATS["total"] += 1
        STATS["last"] = time.time()
        STATS["src"][src] = STATS["src"].get(src, 0) + 1
        WIN.append(time.time())
        STATS["log"].appendleft(dict(ts=time.time(), src=src, cow_id=cid, ok=True,
                                     msg=f"T={r['temp_c']} feed={r['feed_kg']} milk={r['milk_l']} -> {f}/{t}/{h} P(red)={pr['p_red']:.2f}"))
        return dict(cow_id=cid, states=dict(feed=f, temp=t, health=h), risk=pr)
    except Exception as e:
        STATS["rejected"] += 1
        STATS["log"].appendleft(dict(ts=time.time(), src=src, cow_id=str(p.get("cow_id")), ok=False, msg=str(e)))
        raise


def key_ok():
    k = os.environ.get("GATEWAY_KEY")
    return not k or request.headers.get("X-API-Key") == k


@app.post("/api/gateway/ingest")
def gw_ingest():
    if not key_ok():
        return jsonify(error="bad api key"), 401
    body = request.get_json(force=True, silent=True)
    items = body if isinstance(body, list) else [body]
    res, errs = [], []
    for i, it in enumerate(items):
        try:
            res.append(ingest(it or {}, "http"))
        except Exception as e:
            errs.append(dict(index=i, error=str(e)))
    return jsonify(accepted=len(res), errors=errs, results=res), (200 if res else 400)


@app.post("/api/gateway/csv")
def gw_csv():
    f = request.files.get("file")
    if not f:
        return jsonify(error="no file"), 400
    ok, errs = 0, []
    for i, row in enumerate(csv.DictReader(io.StringIO(f.read().decode("utf-8-sig")))):
        row = {k.strip().lower(): v for k, v in row.items() if k}
        t = row.get("ts") or row.get("timestamp")
        try:
            if t:
                try: row["ts"] = float(t)
                except ValueError: row["ts"] = datetime.fromisoformat(t).timestamp()
            ingest(row, "csv")
            ok += 1
        except Exception as e:
            errs.append(f"row {i + 2}: {e}")
    return jsonify(accepted=ok, errors=errs[:20])


def start_mqtt():
    host = os.environ.get("MQTT_HOST")
    if not host:
        return
    try:
        import paho.mqtt.client as mqtt
        cl = mqtt.Client()
        cl.on_connect = lambda c, *a: c.subscribe("dairy/+/telemetry")
        def on_msg(c, u, m):
            try:
                d = json.loads(m.payload)
                d.setdefault("cow_id", m.topic.split("/")[1])
                ingest(d, "mqtt")
            except Exception:
                pass
        cl.on_message = on_msg
        cl.connect(host, int(os.environ.get("MQTT_PORT", 1883)))
        cl.loop_start()
        print("MQTT gateway listening on", host)
    except Exception as e:
        print("MQTT disabled:", e)


# ---------------------------------------------------------------- ESP32 simulator
MODES = {"normal": dict(temp=38.6, act=66, rum=470, feed=21, milk=1.0, env=24, hum=55),
         "heat": dict(temp=39.8, act=52, rum=420, feed=15, milk=.85, env=34, hum=75),
         "fever": dict(temp=40.6, act=28, rum=290, feed=11, milk=.55, env=25, hum=60),
         "lowfeed": dict(temp=38.8, act=52, rum=400, feed=11, milk=.8, env=25, hum=55)}
SIM = dict(on=True, cows={})


def gen(s):
    if s["mode"] == "normal" and random.random() < 0.003:
        s["mode"], s["ttl"] = random.choice(["heat", "fever", "lowfeed"]), random.randint(40, 90)
    elif s["mode"] != "normal" and s["ttl"] > 0:
        s["ttl"] -= 1
        if s["ttl"] == 0: s["mode"] = "normal"
    m = MODES[s["mode"]]
    ease = lambda k, tgt, n: s.__setitem__(k, s[k] + 0.25 * (tgt - s[k]) + random.gauss(0, n))
    ease("temp", m["temp"], .08); ease("act", m["act"], 3); ease("rum", m["rum"], 10)
    ease("feed", m["feed"], .6); ease("milk", s["base"] * m["milk"], .4)
    return dict(cow_id=s["id"], temp_c=round(s["temp"], 2), activity=round(s["act"], 1), rumination=round(s["rum"]),
                feed_kg=round(s["feed"], 1), milk_l=round(s["milk"], 1),
                env_temp=round(m["env"] + random.gauss(0, .4), 1), humidity=round(m["hum"] + random.gauss(0, 2), 1))


def new_sim(cid, base):
    SIM["cows"][cid] = dict(id=cid, mode="normal", ttl=0, base=base, temp=38.6, act=66, rum=470, feed=21, milk=base)


def sim_loop():
    while True:
        time.sleep(2)
        if SIM["on"]:
            for s in list(SIM["cows"].values()):
                try: ingest(gen(s), "sim")
                except Exception: pass


def offline_loop():
    while True:
        time.sleep(10)
        now = time.time()
        for cow in q("select * from cows"):
            cow = get_cow(cow["id"])
            last = one("select ts from readings where cow_id=? order by ts desc limit 1", (cow["id"],))
            if not last or now - last["ts"] > 3600:
                continue
            age, lim = now - last["ts"], cow["cfg"]["offline_s"]
            if age > lim:
                apply_alerts(cow, [("SENSOR_OFFLINE", "critical" if age > 3 * lim else "warning", f"No data for {int(age)} s")], 0)
                CLEAR[(cow["id"], "SENSOR_OFFLINE")] = 0


def seed():
    if q("select id from cows"):
        for c in q("select id,baseline_milk from cows"): new_sim(c["id"], c["baseline_milk"])
        return
    names = ["Lakshmi", "Gauri", "Kamdhenu", "Nandini", "Radha", "Sita", "Durga", "Tulsi", "Ganga", "Yamuna"]
    for i, n in enumerate(names, 1):
        cid, base = f"COW{i:03d}", round(random.uniform(15, 24), 1)
        ensure_cow(cid, name=n, baseline_milk=base)
        new_sim(cid, base)
        s = SIM["cows"][cid]
        for k in range(60):
            ingest({**gen({**s, "mode": "normal", "ttl": 0}), "ts": time.time() - (60 - k) * 30}, "sim", evaluate=False)


# ---------------------------------------------------------------- read APIs
def status_of(cid):
    al = q("select severity from alerts where cow_id=? and status!='resolved'", (cid,))
    top = max([SEV[a["severity"]] for a in al], default=0)
    return {0: "NORMAL", 1: "WATCH", 2: "AT RISK", 3: "CRITICAL"}[top], len(al)


@app.get("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


@app.get("/api/fleet")
def fleet():
    now, out = time.time(), []
    for cow in q("select * from cows order by id"):
        last = one("select * from readings where cow_id=? order by ts desc limit 1", (cow["id"],))
        st, n = status_of(cow["id"])
        sp = q("select temp_c,milk_l,p_red from readings where cow_id=? order by ts desc limit 40", (cow["id"],))[::-1]
        cfg = get_cow(cow["id"])["cfg"]
        out.append(dict(cow=cow, last=last, status=st, open_alerts=n, spark=sp, snoozed=cow["snooze_until"] > now,
                        offline=bool(last and now - last["ts"] > cfg["offline_s"])))
    return jsonify(out)


@app.get("/api/cow/<cid>")
def cow_detail(cid):
    cow = get_cow(cid)
    if not cow:
        return jsonify(error="unknown cow"), 404
    n = int(request.args.get("n", 120))
    rs = q("select * from readings where cow_id=? order by ts desc limit ?", (cid, n))[::-1]
    last = rs[-1] if rs else None
    bn = None
    if last:
        f, t, h = last["feed_s"], last["temp_s"], last["health_s"]
        bn = dict(feed=f, temp=t, health=h,
                  q1=bayes.infer("Milk", {"Feed": f, "Temp": t})["Reduced"],
                  q2=bayes.infer("Milk", {"Feed": f, "Health": h})["Reduced"],
                  q3=bayes.infer("Health", {"Milk": "Reduced", "Feed": f})["Abnormal"])
    day = [r for r in rs if r["ts"] > time.time() - 86400]
    avg = lambda k: round(sum(r[k] for r in day if r[k] is not None) / max(1, len([r for r in day if r[k] is not None])), 2)
    stats = dict(n=len(rs), avg_temp=avg("temp_c") if day else None, avg_milk=avg("milk_l") if day else None,
                 max_temp=max([r["temp_c"] for r in day if r["temp_c"]], default=None),
                 max_risk=max([r["p_red"] for r in day], default=None)) if day else {}
    st, nopen = status_of(cid)
    return jsonify(cow=cow, readings=rs, bayes=bn, stats=stats, status=st, open_alerts=nopen,
                   alerts=q("select * from alerts where cow_id=? order by updated desc limit 40", (cid,)))


@app.post("/api/cow/<cid>")
def cow_update(cid):
    cow, d = get_cow(cid), request.get_json(force=True)
    if not cow:
        return jsonify(error="unknown cow"), 404
    for k in ["name", "breed", "pen"]:
        if k in d: ex(f"update cows set {k}=? where id=?", (str(d[k])[:40], cid))
    for k in ["parity", "lactation_day", "weight_kg", "baseline_milk"]:
        if d.get(k) not in (None, ""): ex(f"update cows set {k}=? where id=?", (float(d[k]), cid))
    cfg = {k: float(d["cfg"][k]) for k in DEF if k in d.get("cfg", {}) and d["cfg"][k] != ""}
    ex("update cows set cfg=? where id=?", (json.dumps({**cow["cfg"], **cfg}), cid))
    return jsonify(ok=True)


@app.post("/api/cow/<cid>/snooze")
def snooze(cid):
    m = float((request.get_json(force=True) or {}).get("minutes", 0))
    ex("update cows set snooze_until=? where id=?", (time.time() + m * 60 if m > 0 else 0, cid))
    return jsonify(ok=True)


@app.get("/api/alerts")
def alerts():
    st, cid = request.args.get("status"), request.args.get("cow")
    sql, a = "select * from alerts where 1=1", []
    if st == "active": sql += " and status!='resolved'"
    elif st: sql += " and status=?"; a.append(st)
    if cid: sql += " and cow_id=?"; a.append(cid)
    return jsonify(q(sql + " order by (status='resolved'), updated desc limit 200", a))


@app.post("/api/alerts/<int:aid>/<act>")
def alert_act(aid, act):
    if act not in ("ack", "resolve"):
        return jsonify(error="bad action"), 400
    ex("update alerts set status=?,updated=? where id=?", ("ack" if act == "ack" else "resolved", time.time(), aid))
    return jsonify(ok=True)


@app.get("/api/stream")
def stream():
    return jsonify(q("select * from readings order by id desc limit 14"))


@app.get("/api/gateway")
def gateway():
    now = time.time()
    return jsonify(total=STATS["total"], rejected=STATS["rejected"], last=STATS["last"], src=STATS["src"],
                   rate=len([t for t in WIN if t > now - 60]), log=list(STATS["log"]), sim=SIM["on"],
                   modes={c: s["mode"] for c, s in SIM["cows"].items()}, mqtt=bool(os.environ.get("MQTT_HOST")),
                   key_required=bool(os.environ.get("GATEWAY_KEY")))


@app.post("/api/sim")
def sim_toggle():
    SIM["on"] = bool((request.get_json(force=True) or {}).get("on"))
    return jsonify(on=SIM["on"])


@app.post("/api/sim/scenario")
def sim_scenario():
    d = request.get_json(force=True)
    s = SIM["cows"].get(d.get("cow_id"))
    if not s or d.get("mode") not in MODES:
        return jsonify(error="unknown cow/mode (simulated cows only)"), 400
    s["mode"], s["ttl"] = d["mode"], (0 if d["mode"] == "normal" else 10 ** 6)
    return jsonify(ok=True)


@app.get("/api/bayes")
def bayes_info():
    return jsonify(bayes.summary())


@app.post("/api/bayes/params")
def bayes_params():
    try:
        bayes.set_params(request.get_json(force=True))
    except Exception as e:
        return jsonify(error=str(e)), 400
    return jsonify(bayes.summary())


@app.post("/api/bayes/query")
def bayes_query():
    d = request.get_json(force=True)
    ev = {k: v for k, v in d.get("evidence", {}).items() if v}
    return jsonify(dist=bayes.infer(d["query"], ev), n_evidence=len(ev))


if __name__ == "__main__":
    seed()
    for fn in (sim_loop, offline_loop):
        threading.Thread(target=fn, daemon=True).start()
    start_mqtt()
    app.run(host=os.environ.get("HOST", "0.0.0.0"), port=int(os.environ.get("PORT", 5000)), debug=False, threaded=True)
