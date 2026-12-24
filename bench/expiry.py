"""maxLifetime expiry (180 s here, 8 h by default): what happens to a chat and a job that are still running?"""
import asyncio, time
from common import Client, new_user, save


async def main():
    async with Client("shortlife") as c:
        s, out = new_user("expiry"), {"probes": []}
        a = await c.chat(s, "A", "remember", model="sim")
        out["vm1"], t0 = a["start"]["boot_id"], time.time()
        await c.call(s, {"action": "start_job", "chat_id": "A", "kind": "io", "args": {"seconds": 600}})
        long = asyncio.create_task(c.chat(s, "L", "long", model="sim", sim={"ttft_ms": 100, "tokens": 2500, "gap_ms": 100}))
        while time.time() - t0 < 235:
            r = await c.chat(s, "A", "again", model="sim", sim={"ttft_ms": 50, "tokens": 2, "gap_ms": 10})
            st = r.get("start", {})
            out["probes"].append({"at": r["sent"] - t0, "total": r.get("total"), "error": r.get("error"), "vm": st.get("boot_id"),
                                  "from": st.get("context_from"), "items": st.get("context_items")})
            await asyncio.sleep(0.5)
        l = await long
        out["long"] = {"error": l.get("error"), "ended_at": time.time() - t0, "sent_at": l["sent"] - t0}
        out["jobs"] = (await c.call(s, {"action": "jobs"}, retries=5))["jobs"]
    save("expiry", out)
    prev = None
    for p in out["probes"]:
        k = (p["vm"], (p["error"] or "")[:60])
        if k != prev:
            print(round(p["at"], 1), k, p["from"], p["items"], p["total"] and round(p["total"]))
        prev = k
    print(out["long"], [j["status"] for j in out["jobs"]])


asyncio.run(main())
