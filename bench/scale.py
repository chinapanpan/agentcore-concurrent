"""Vertical scaling: open-loop user traffic while load is stepped up inside the same microVM.

  scale.py cpu  <runtime> <tag> [stages=0:15,6:20]   0->2->4->8->12 busy processes by default
  scale.py mem  <runtime> <tag> <total_mb> [noprotect]
  scale.py soak <runtime> <tag> <minutes>   8 busy processes held for a long time
"""
import asyncio, sys, time

from common import Client, new_user, save

SIM = {"model": "sim", "sim": {"ttft_ms": 100, "tokens": 10, "gap_ms": 20}}
STAGES = [(0, 15), (2, 20), (4, 20), (8, 20), (12, 20), (0, 10)]


async def scenario(kind, runtime, tag, extra):
    opts = {k: int(v) for k, v in (x.split("=") for x in extra if "=" in x and not x.startswith("stages"))}  # nice=10, limit_mb=6000
    out = {"kind": kind, "opts": opts, "runtime": runtime, "tag": tag, "probes": [], "monitor": [], "load": [], "stages": []}
    async with Client(runtime) as c:
        s = new_user(f"{kind}{tag}")
        t = time.time()
        first = await c.chat(s, "warm", **SIM)
        out["cold_ms"], out["t0"] = (time.time() - t) * 1000, time.time()
        if "error" in first:
            raise SystemExit(first["error"])
        out["idle_stats"] = await c.call(s, {"action": "stats"})
        stop, tasks = asyncio.Event(), set()

        async def monitor():
            while not stop.is_set():
                try:
                    async for _, ev in c.events(s, {"action": "monitor", "seconds": 3000, "every": 5 if kind == "soak" else 0.25}):
                        out["monitor"].append(ev)
                        if stop.is_set():
                            return
                except Exception as e:
                    out["monitor"].append({"t": time.time(), "error": str(e)[:200]})
                    await asyncio.sleep(1)

        async def probe(i, tool):
            r = await c.chat(s, f"p{i % 20}", tool_units=30 if tool else 0, **SIM)
            out["probes"].append({**r, "tool_turn": tool})

        async def prober():
            # Open loop: the send schedule never waits for replies. Every other turn makes a short CPU tool call.
            i, period = 0, 2.0 if kind == "soak" else 0.25
            base = time.time()
            while not stop.is_set():
                tasks.add(asyncio.create_task(probe(i, i % 2 == 1)))
                i += 1
                await asyncio.sleep(max(0, base + i * period - time.time()))

        async def load(n, argv, protect=True):
            try:
                async for _, ev in c.events(s, {"action": "load", "n": n, "argv": argv, "protect": protect, **opts}):
                    out["load"].append({**ev, "n": n})
            except Exception as e:
                out["load"].append({"t": time.time(), "kind": "error", "error": str(e)[:200]})

        mon, pro = asyncio.create_task(monitor()), asyncio.create_task(prober())
        if kind == "cpu":
            custom = [x[7:] for x in extra if x.startswith("stages=")]
            for n, secs in [tuple(map(int, p.split(":"))) for p in custom[0].split(",")] if custom else STAGES:
                out["stages"].append({"t": time.time(), "n": n, "secs": secs})
                await (load(n, ["cpu", secs]) if n else asyncio.sleep(secs))
        elif kind == "mem":
            total, protect = int(extra[0]), "noprotect" not in extra
            await asyncio.sleep(10)
            for _ in range(2 if total <= 28672 and runtime == "flex" else 1):   # second ramp: is it faster once grown?
                out["stages"].append({"t": time.time(), "n": total})
                await load(1, ["mem", total, 512, 250, 5], protect)
                await asyncio.sleep(5)
        else:
            out["stages"].append({"t": time.time(), "n": 8})
            await load(8, ["cpu", float(extra[0]) * 60])
        await asyncio.sleep(3)
        stop.set()
        await asyncio.gather(mon, pro)
        await asyncio.wait(tasks, timeout=60)
    print(save(f"{kind}-{runtime}-{tag}", out), "cold", round(out["cold_ms"]), "probes", len(out["probes"]),
          "errors", sum("error" in p for p in out["probes"]), flush=True)


asyncio.run(scenario(sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]))
