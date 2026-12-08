"""Exact Bayesian-network inference (enumeration) for dairy milk-production risk.

Structure:  Feed -> Health <- Temp ;  Health -> Milk
Every CPT value lives in P below (editable live from the dashboard).
"""
import itertools, json, os

PF = os.path.join(os.path.dirname(os.path.abspath(__file__)), "bayes_params.json")
DEFAULT = dict(pF=.30, pT=.20,                       # P(Feed=Low), P(Temp=High)
               h_LH=.90, h_LN=.60, h_NH=.70, h_NN=.10,  # P(Health=Abnormal | Feed, Temp)
               m_A=.80, m_N=.15)                     # P(Milk=Reduced | Health)
P = dict(DEFAULT)
try:
    P.update(json.load(open(PF)))
except Exception:
    pass

VARS = ["Feed", "Temp", "Health", "Milk"]
STATES = {"Feed": ["Low", "Normal"], "Temp": ["High", "Normal"],
          "Health": ["Abnormal", "Normal"], "Milk": ["Reduced", "Normal"]}


def set_params(d):
    new = dict(P)
    for k in DEFAULT:
        if k in d:
            v = float(d[k])
            if not 0 <= v <= 1:
                raise ValueError(f"{k} must be between 0 and 1")
            new[k] = v
    P.update(new)
    json.dump(P, open(PF, "w"))


def joint(a):
    f, t, h, m = a["Feed"], a["Temp"], a["Health"], a["Milk"]
    p = (P["pF"] if f == "Low" else 1 - P["pF"]) * (P["pT"] if t == "High" else 1 - P["pT"])
    ph = P["h_" + f[0] + t[0]]
    p *= ph if h == "Abnormal" else 1 - ph
    pm = P["m_A"] if h == "Abnormal" else P["m_N"]
    return p * (pm if m == "Reduced" else 1 - pm)


def rows(evidence):
    ev = {k: v for k, v in (evidence or {}).items() if v}
    for vals in itertools.product(*[STATES[v] for v in VARS]):
        a = dict(zip(VARS, vals))
        if all(a[k] == v for k, v in ev.items()):
            yield a, joint(a)


def infer(query, evidence):
    d = {s: 0.0 for s in STATES[query]}
    for a, j in rows(evidence):
        d[a[query]] += j
    z = sum(d.values())
    return {k: (v / z if z else 0.0) for k, v in d.items()}


def trace(query, state, evidence):
    rs = [dict(assign=a, joint=j, num=a[query] == state) for a, j in rows(evidence)]
    den = sum(r["joint"] for r in rs)
    num = sum(r["joint"] for r in rs if r["num"])
    return dict(rows=rs, num=num, den=den, value=num / den if den else 0.0)


QUERIES = [
    ("i", "P(Milk=Reduced | Feed=Low, Temp=High)", "Milk", "Reduced", {"Feed": "Low", "Temp": "High"}),
    ("ii", "P(Milk=Reduced | Feed=Low, Health=Abnormal)", "Milk", "Reduced", {"Feed": "Low", "Health": "Abnormal"}),
    ("iii", "P(Health=Abnormal | Milk=Reduced, Feed=Low)", "Health", "Abnormal", {"Milk": "Reduced", "Feed": "Low"}),
]


def summary():
    return dict(params=P, queries=[dict(id=i, text=t, **trace(q, s, e)) for i, t, q, s, e in QUERIES])
