"""Reduce results/raw to results/summary.json, the only data the report page uses. No ids, ARNs or session names."""
import glob, json, os, statistics as st
from analyze import cpu
from common import ROOT, pct

load = lambda n: json.load(open(f"{ROOT}/results/raw/{n}.json"))
names = lambda p: sorted(os.path.basename(f)[:-5] for f in glob.glob(f"{ROOT}/results/raw/{p}.json"))
med = lambda v: round(st.median(v), 1)
S = {}


def stages(pattern):
    runs = [cpu(load(n)) for n in names(pattern)]
    out = []
    for i, r in enumerate(runs[0]):
        rows = [x[i] for x in runs]
        out.append({"n": r["n"], "runs": len(runs), "cores": med([x["cores"] for x in rows]),
                    "chat": med([x["chat_ms"][0] for x in rows]), "chat95": med([x["chat_ms"][1] for x in rows]),
                    "tool": med([x["tool_ms"][0] for x in rows]), "tool95": med([x["tool_ms"][1] for x in rows]),
                    # first full second vs. the stage average; 1.0 means no warm-up
                    "first_s": round(min(x["first5"][1] / x["units_s"] for x in rows), 3) if r["n"] else None})
    return out


S["cpu"] = {"default": stages("cpu-default-r*"), "flex": stages("cpu-flex-r*")}


def tier(name):
    # microVMs land on one of two CPU speeds; units per core-second tells which.
    r = next(x for x in cpu(load(name)) if x["n"] == 2)
    return "fast" if r["units_s"] / r["cores"] > 400 else "slow"


# Tool latency depends on raw core speed, so compare default and flex on the same tier only.
S["tool_by_tier"] = {t: {k: {"runs": len(rs), "ms": {str(n): med([next(x for x in cpu(load(r)) if x["n"] == n)["tool_ms"][0] for r in rs])
                                                      for n in (2, 4, 8, 12)}}
                         for k in ("default", "flex") if (rs := [r for r in names(f"cpu-{k}-r*") if tier(r) == t])}
                     for t in ("fast", "slow")}
S["nice"] = stages("cpu-flex-nice*")
S["head"] = stages("cpu-flex-head*")

d = load("cpu-flex-r1")
t0, b = d["stages"][0]["t"], {}
for x in d["load"]:
    if x["kind"] == "cpu":
        k = int((x["t"] - t0) * 2) / 2
        b[k] = b.get(k, 0) + x["cpu"] / 0.5
S["timeline"] = {"cores": [[k, round(v, 2)] for k, v in sorted(b.items())],
                 "stages": [[round(s["t"] - t0, 1), s["n"]] for s in d["stages"]],
                 "chat": [[round(p["sent"] - t0, 2), round(p["total"] - 300)] for p in d["probes"] if "total" in p and not p["tool_turn"] and p["sent"] > t0]}

d = load("soak-flex-s1")
t0, m = d["stages"][0]["t"], {}
for x in d["load"]:
    if x["kind"] == "cpu":
        m.setdefault(int((x["t"] - t0) / 60), []).append(x["cpu"])
P = [p for p in d["probes"] if t0 < p["sent"] < t0 + 1800]
S["soak"] = {"cores": [round(sum(m[k]) / 60, 2) for k in range(30)], "probes": len(P), "errors": sum("error" in p for p in P),
             "chat": pct([p["total"] - 300 for p in P if not p["tool_turn"]], 50, 95, 99)}

S["mem"] = {}
for n in names("mem-flex-r*"):
    d = load(n)
    cut = d["stages"][1]["t"]
    P = [p for p in d["probes"] if p["sent"] > d["stages"][0]["t"]]
    S["mem"][n[-2:]] = {"first": [[x["mb"], round(x["step_ms"], 1)] for x in d["load"] if x["kind"] == "mem" and x["t"] < cut],
                        "second": [[x["mb"], round(x["step_ms"], 1)] for x in d["load"] if x["kind"] == "mem" and x["t"] > cut],
                        "chat": pct([p["total"] - 300 for p in P if "total" in p and not p["tool_turn"]], 50, 95), "probes": len(P),
                        "errors": sum("error" in p for p in P)}
S["oom"] = {}
for n in ("mem-default-protect", "mem-default-noprotect", "mem-flex-oom", "mem-default-limit"):
    d = load(n)
    bad = [p for p in d["probes"] if "error" in p]
    vms = {m["boot_id"] for m in d["monitor"] if "boot_id" in m}
    good = [p for p in d["probes"] if "total" in p and bad and p["sent"] > bad[0]["sent"]]
    # A failed turn may have been sent before the crash; the outage starts at the first turn that got a hard HTTP error.
    hard = sorted(p["sent"] for p in bad if "HTTP" in p["error"])
    S["oom"][n] = {"last_mb": max(x["mb"] for x in d["load"] if x["kind"] == "mem"), "vm_replaced": len(vms) > 1,
                   "failed_turns": len(bad), "outage_s": round(min(p["sent"] for p in good if p["sent"] > hard[0]) - hard[0], 1) if hard else 0,
                   "first_ok_ms": round(min(good, key=lambda p: p["sent"])["total"]) if good else None}

S["conn"] = [{"runtime": d["runtime"], "n": d["n"], "ok": d["ok"], "p50": d["overhead_ms"][0], "p95": d["overhead_ms"][1]}
             # Isolated reruns (tag "solo") replace the runs that shared the client with other load.
             for d in sorted(map(load, [n for n in names("conn-*") if n.endswith("solo") or n[:-1] + "solo" not in names("conn-*")]), key=lambda d: (d["runtime"], d["n"]))]
S["jobs"] = [{"runtime": d["runtime"], "n": d["n"], "ok": d["ok"], "p50": d["overhead_ms"][0], "p95": d["overhead_ms"][1],
              "rss": d["during"]["rss_mb"], "running": d["during"]["jobs"]} for d in map(load, names("jobs-*"))]
S["slots"] = [{k: d[k] for k in ("runtime", "rps", "close", "sent", "failed", "peak_inflight", "first_fail_s")} for d in map(load, names("slots-*"))]
d = load("mem-flex-oom")
S["mem_fast_vm_ms"] = med([x["step_ms"] for x in d["load"] if x["kind"] == "mem"])
S["demo"] = [{"name": r["name"], "ok": r["ok"]} for r in load("demo")]
d = load("expiry")
v1 = d["probes"][0]["vm"]
new = next(p for p in d["probes"] if p["vm"] and p["vm"] != v1)
S["expiry"] = {"at": round(new["at"]), "first_ms": round(new["total"]), "items": new["items"], "from": new["from"],
               "failed": sum(bool(p["error"]) for p in d["probes"])}
cold = {r: [load(n)["cold_ms"] for n in names(f"*-{r}-*") if "cold_ms" in load(n)] for r in ("default", "flex")}
S["cold_ms"] = {r: {"n": len(v), "p50": round(st.median(v)), "min": round(min(v)), "max": round(max(v))} for r, v in cold.items()}
json.dump(S, open(f"{ROOT}/results/summary.json", "w"), ensure_ascii=False, separators=(",", ":"))
for k in ("tool_by_tier", "cpu", "nice", "head", "oom", "conn", "jobs", "slots", "expiry", "cold_ms"):
    print(k, json.dumps(S[k], ensure_ascii=False)[:1500])
