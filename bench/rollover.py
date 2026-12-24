"""Keep one session busy while a new runtime version is deployed: is a running microVM replaced?"""
import asyncio, sys, time
from common import Client, new_user, save


async def main(rt, seconds):
    out = {"seen": []}
    async with Client(rt) as c:
        s, t0 = new_user("roll"), time.time()
        await c.call(s, {"action": "start_job", "chat_id": "A", "kind": "io", "args": {"seconds": seconds}})
        while time.time() - t0 < seconds:
            r = await c.chat(s, "A", "x", model="sim", sim={"ttft_ms": 50, "tokens": 2, "gap_ms": 10})
            out["seen"].append({"t": time.time(), "vm": r.get("start", {}).get("boot_id"), "error": r.get("error"), "ms": r.get("total")})
            await asyncio.sleep(2)
        out["after"] = [j["status"] for j in (await c.call(s, {"action": "jobs"}))["jobs"]]
    save(f"rollover-{rt}", out)
    print(len(out["seen"]), "turns; vms", {x["vm"] for x in out["seen"]}, "errors", [x["error"] for x in out["seen"] if x["error"]], out["after"])


asyncio.run(main(sys.argv[1], int(sys.argv[2])))
