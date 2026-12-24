"""Concurrency inside one microVM.

  conc.py conn <runtime> <n> <tag>    n chats streaming at once (each its own HTTP connection)
  conc.py jobs <runtime> <n> <tag>    n chats each with a running background job, plus user traffic
"""
import asyncio, sys, time

from common import Client, new_user, pct, save


async def main(kind, runtime, n, tag):
    async with Client(runtime) as c:
        s = new_user(f"{kind}{n}{tag}")
        await c.chat(s, "warm", model="sim")
        base = await c.call(s, {"action": "stats"})
        out = {"kind": kind, "runtime": runtime, "n": n, "tag": tag, "base": base}
        if kind == "conn":
            sim = {"model": "sim", "sim": {"ttft_ms": 8000, "tokens": 40, "gap_ms": 100}}  # 12 s ideal; all n overlap

            async def one(i):
                await asyncio.sleep(i * 3 / n)
                return await c.chat(s, f"c{i}", **sim)
            runs = [asyncio.create_task(one(i)) for i in range(n)]
            await asyncio.sleep(6)
            try:
                out["during"] = await c.call(s, {"action": "stats"})
            except Exception as e:
                out["during"] = {"error": str(e)[:200]}
            rs, ideal = await asyncio.gather(*runs), 12000
        else:
            t = time.time()
            # Paced starts: finished requests keep occupying connection slots for a while (see slots.py).
            rate = 30 if runtime == "flex" else 8

            async def start(i):
                await asyncio.sleep(i / rate)
                return await c.call(s, {"action": "start_job", "chat_id": f"c{i}", "kind": "io", "args": {"seconds": n / rate + 40}})
            started = await asyncio.gather(*[start(i) for i in range(n)], return_exceptions=True)
            out["start_s"] = time.time() - t
            out["start_errors"] = [str(x)[:150] for x in started if isinstance(x, Exception)]
            out["during"] = await c.call(s, {"action": "stats"})
            sim, tasks = {"model": "sim", "sim": {"ttft_ms": 100, "tokens": 10, "gap_ms": 20}}, []
            for i in range(80):
                tasks.append(asyncio.create_task(c.chat(s, f"c{i}", **sim)))
                await asyncio.sleep(0.2)
            rs, ideal = await asyncio.gather(*tasks), 300
        ok = [r for r in rs if "error" not in r]
        errs = {}
        for r in rs:
            if "error" in r:
                errs[r["error"][:120]] = errs.get(r["error"][:120], 0) + 1
        out.update(ok=len(ok), errors=errs, overhead_ms=pct([r["total"] - ideal for r in ok], 50, 95, 99),
                   start_ms=pct([r["start"]["at"] for r in ok], 50, 95, 99))
        out["reject_ms"] = pct([r["failed_ms"] for r in rs if "failed_ms" in r], 50, 95)
        save(f"{kind}-{runtime}-{n}-{tag}", out)
        d = out["during"]
        print(kind, runtime, n, "ok", len(ok), "overhead p50/95/99", out["overhead_ms"], "start", out["start_ms"],
              "runs", d.get("runs"), "jobs", d.get("jobs"), "rss", d.get("rss_mb"), "lag", round(d.get("loop_lag_ms", -1), 1),
              "reject_ms", out["reject_ms"], "starterr", len(out.get("start_errors", [])), errs, flush=True)


asyncio.run(main(sys.argv[1], sys.argv[2], int(sys.argv[3]), sys.argv[4]))
