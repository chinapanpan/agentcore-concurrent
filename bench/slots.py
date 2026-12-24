"""Open-loop short requests to one microVM. Shows how fast connection slots are given back.

  slots.py <runtime> <rps> <close:0|1>
"""
import asyncio, sys, time
from common import Client, new_user, pct, save


async def main(rt, rps, close):
    async with Client(rt) as c:
        s = new_user("slots")
        body = {"action": "stats", "close": bool(close)}
        await c.call(s, body)
        ok, bad, now, peak, t0 = [], [], 0, 0, time.time()

        async def one():
            nonlocal now, peak
            now += 1
            peak = max(peak, now)
            t = time.time()
            try:
                await c.call(s, body)
                ok.append((time.time() - t) * 1000)
            except Exception as e:
                bad.append((time.time() - t0, str(e)[:80]))
            now -= 1
        tasks = []
        for i in range(rps * 20):
            tasks.append(asyncio.create_task(one()))
            await asyncio.sleep(max(0, t0 + (i + 1) / rps - time.time()))
        await asyncio.gather(*tasks)
        out = {"runtime": rt, "rps": rps, "close": close, "sent": rps * 20, "failed": len(bad), "peak_inflight": peak,
               "first_fail_s": round(bad[0][0], 1) if bad else None, "ms": pct(ok, 50, 95, 99), "errors": sorted({b[1] for b in bad})}
        save(f"slots-{rt}-{rps}-{close}", out)
        print(out, flush=True)


asyncio.run(main(sys.argv[1], int(sys.argv[2]), int(sys.argv[3])))
