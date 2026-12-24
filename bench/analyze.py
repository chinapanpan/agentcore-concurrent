"""Summarize raw scale results: throughput per stage, burst onset, and what the user felt."""
import glob, json, sys
from common import pct

IDEAL = 300


def cpu(d):
    rows, ends = [], [s["t"] for s in d["stages"][1:]] + [9e18]
    for s, end in zip(d["stages"], ends):
        # Server and client clocks differ slightly; both are NTP-synced and buckets are 500 ms.
        L = [x for x in d["load"] if x.get("kind") == "cpu" and s["t"] <= x["t"] < end + 1 and x["n"] == s["n"]]
        P = [p for p in d["probes"] if s["t"] <= p["sent"] < min(end, s["t"] + s["secs"]) and "total" in p]
        plain = [p["total"] - IDEAL for p in P if not p["tool_turn"]]
        tool = [p["tool"]["wall_ms"] for p in P if p["tool_turn"]]
        t0 = min((x["t"] - x["wall"] for x in L), default=0)
        sec = {}
        for x in L:
            sec.setdefault(int(x["t"] - t0), []).append(x["units"])
        rows.append({"n": s["n"], "units_s": round(sum(x["units"] for x in L) / s["secs"]) if L else 0,
                     "cores": round(sum(x["cpu"] for x in L) / s["secs"], 2), "worst_ms": round(max((x["worst_ms"] for x in L), default=0)),
                     "first5": [sum(sec.get(k, [0])) for k in range(6)],
                     "chat_ms": pct(plain, 50, 95, 99), "tool_ms": pct(tool, 50, 95, 99),
                     "lag": pct([m["loop_lag_ms"] for m in d["monitor"] if "loop_lag_ms" in m and s["t"] <= m["t"] < end], 50, 95, 100)})
    return rows


def main():
    for f in sorted(glob.glob("results/raw/cpu-*.json")):
        print(f.split("/")[-1])
        for r in cpu(json.load(open(f))):
            print("  ", r)
    for f in sorted(glob.glob("results/raw/mem-*.json")):
        d = json.load(open(f))
        print(f.split("/")[-1])
        for i, s in enumerate(d["stages"]):
            end = d["stages"][i + 1]["t"] if i + 1 < len(d["stages"]) else 9e18
            m = [x for x in d["load"] if s["t"] <= x["t"] < end]
            st = [(x["mb"], round(x["step_ms"])) for x in m if x["kind"] == "mem"]
            P = [p for p in d["probes"] if s["t"] <= p["sent"] < end]
            print("   ramp", i, "steps", st, [x for x in m if x["kind"] not in ("mem", "cpu")])
            print("   chat", pct([p["total"] - IDEAL for p in P if "total" in p and not p["tool_turn"]], 50, 95, 100),
                  "tool", pct([p["tool"]["wall_ms"] for p in P if "tool" in p], 50, 95, 100), "errors", {p["error"][:90] for p in P if "error" in p})
        ids = []
        for x in d["monitor"]:
            k = x.get("boot_id", x.get("error"))
            if not ids or ids[-1] != k:
                ids.append(k)
        print("   vm ids", ids, "min avail", min(x["mem_avail_mb"] for x in d["monitor"] if "mem_avail_mb" in x))


if __name__ == "__main__":
    main()
