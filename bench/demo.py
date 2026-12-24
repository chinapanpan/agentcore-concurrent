"""Functional check: one user, several chats, one microVM. Uses the real model."""
import asyncio, sys, time

import boto3

from common import REGION, Client, new_user, save

results = []


def check(name, ok, **detail):
    results.append({"name": name, "ok": bool(ok), **detail})
    print("PASS" if ok else "FAIL", name, detail, flush=True)


async def main():
    async with Client("default") as c:
        s = new_user("demo")
        first = await c.chat(s, "A", "My project codename is ORCHID. Reply only: noted.")
        check("first turn", "text" in first, ttft_ms=first.get("ttft"), err=first.get("error"))
        vm = first["start"]["boot_id"]
        b = await c.chat(s, "B", "My project codename is WALNUT. Reply only: noted.")
        a2, b2 = await asyncio.gather(c.chat(s, "A", "What is my project codename? One word."),
                                      c.chat(s, "B", "What is my project codename? One word."))
        check("two chats share one microVM", {x["start"]["boot_id"] for x in (b, a2, b2)} == {vm})
        check("contexts do not mix", "ORCHID" in a2["text"].upper() and "WALNUT" in b2["text"].upper(),
              A=a2["text"], B=b2["text"], context_from=a2["start"]["context_from"])

        # Switch away mid-answer: drop the connection, use another chat, come back.
        run_id, seen = None, 0
        async for _, ev in c.events(s, {"action": "chat", "chat_id": "C", "message": "hi", "model": "sim",
                                        "sim": {"ttft_ms": 200, "tokens": 100, "gap_ms": 50}}):
            run_id, seen = ev.get("run_id", run_id), ev["i"] + 1
            if seen >= 12:
                break
        other = await c.chat(s, "A", "Reply only: ok")
        running = {x["chat_id"]: x["running"] for x in (await c.call(s, {"action": "list_chats"}))["chats"]}
        rest = [ev async for _, ev in c.events(s, {"action": "attach", "run_id": run_id, "from": seen})]
        check("switch away and resume the stream", rest[0]["i"] == seen and rest[-1]["type"] == "done"
              and sum(e["type"] == "delta" for e in rest) + seen - 1 == 100, dropped_at=seen, resumed=len(rest))

        # Same chat: serialized. Same request_id: replayed, not re-run.
        sim = {"model": "sim", "sim": {"ttft_ms": 500, "tokens": 20, "gap_ms": 25}}
        x, y = await asyncio.gather(c.chat(s, "D", "one", **sim), c.chat(s, "D", "two", **sim))
        check("same chat is serialized", ("queued" in x) != ("queued" in y), totals=[round(x["total"]), round(y["total"])])
        r1 = await c.chat(s, "E", "once", request_id="turn-1", **sim)
        await c.chat(s, "E", "once", request_id="turn-1", **sim)
        n = len((await c.call(s, {"action": "history", "chat_id": "E"}))["items"])
        check("retry with same request_id runs once", n == 2, items=n)

        job = await c.chat(s, "B", "Start a background job of 600 seconds, then tell me it started.")
        jobs = (await c.call(s, {"action": "jobs"}))["jobs"]
        check("agent starts a background job via tool", any(j["status"] == "running" for j in jobs), text=job.get("text"))

        # Kill the microVM and come back.
        await asyncio.to_thread(boto3.client("bedrock-agentcore", region_name=REGION).stop_runtime_session,
                                agentRuntimeArn=c.arn, runtimeSessionId=s)
        t = time.time()
        await c.call(s, {"action": "stats"}, retries=6)
        cold = time.time() - t
        a3 = await c.chat(s, "A", "What is my project codename? One word.")
        check("new microVM restores the chat from DynamoDB", a3["start"]["boot_id"] != vm and "ORCHID" in a3["text"].upper()
              and a3["start"]["context_from"] == "dynamodb", cold_s=round(cold, 2), load_ms=round(a3["start"]["load_ms"], 1))
        jobs = (await c.call(s, {"action": "jobs"}))["jobs"]
        check("lost job is reported as interrupted", jobs and all(j["status"] == "interrupted" for j in jobs))
    save("demo", results)
    sys.exit(not all(r["ok"] for r in results))


asyncio.run(main())
