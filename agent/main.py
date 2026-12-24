"""One microVM per user, many chats inside it.

runtimeSessionId identifies the user; chat_id travels in the payload.
 - same chat: turns are serialized by a per-chat lock; different chats run concurrently
 - a run is detached from the HTTP connection, so switching chats never cancels it; `attach` resumes the stream
 - history is written through to DynamoDB, so a replacement microVM can restore any chat
"""
import asyncio, functools, json, os, sys, time, uuid

import psutil
import uvicorn
from agents import Agent, OpenAIResponsesModel, Runner, function_tool, set_tracing_disabled
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, StreamingResponse

import store
from sim_model import SimModel

set_tracing_disabled(True)
app = FastAPI()
REGION = os.environ.get("AWS_REGION", "us-west-2")
MODEL_ID = os.environ.get("MODEL_ID", "openai.gpt-5.6-luna")
SESSION_HEADER = "x-amzn-bedrock-agentcore-runtime-session-id"


class VM:
    """Per-microVM state. Created on first request: anything made earlier is shared by all sessions via the snapshot."""
    boot_id = user = started = None
    chats, runs, jobs, tasks = {}, {}, {}, set()
    active_jobs = 0
    lag_ms = 0.0


def spawn(coro):
    t = asyncio.create_task(coro)
    VM.tasks.add(t)
    t.add_done_callback(VM.tasks.discard)
    return t


async def lag_monitor():
    while True:
        t = time.perf_counter()
        await asyncio.sleep(0.02)
        VM.lag_ms = max(VM.lag_ms, (time.perf_counter() - t - 0.02) * 1000)


async def first_request(user):
    VM.boot_id, VM.user, VM.started = os.urandom(6).hex(), user, time.time()
    spawn(lag_monitor())
    # Jobs marked running belong to a microVM that no longer exists.
    for r in await store.query(user, "JOB#"):
        if r["status"] == "running" and r["boot_id"] != VM.boot_id:
            await store.put(user, r["sk"], **{k: v for k, v in r.items() if k not in ("pk", "sk", "status", "updated_at")},
                            status="interrupted")


# ---------- agent ----------
@functools.cache  # built on first use, i.e. after the snapshot; the token callable refreshes itself
def real_model():
    from aws_bedrock_token_generator import provide_token
    from openai import AsyncOpenAI

    async def token():
        return await store.io(provide_token, region=REGION)
    return OpenAIResponsesModel(MODEL_ID, AsyncOpenAI(
        api_key=token, base_url=f"https://bedrock-mantle.{REGION}.api.aws/openai/v1"))


def build_agent(chat_id, body):
    if body.get("model", "real") == "sim":
        return Agent(name="assistant", model=SimModel(**body.get("sim", {})))

    @function_tool
    async def start_background_job(seconds: int) -> str:
        """Start a long-running background job for this chat. Returns the job id."""
        return (await start_job(chat_id, "io", {"seconds": seconds}))["job_id"]

    @function_tool
    async def list_jobs() -> str:
        """List background jobs of this chat with their status."""
        rows = await store.query(VM.user, "JOB#")
        return json.dumps([{"job_id": r["job_id"], "status": r["status"]} for r in rows if r["chat_id"] == chat_id])

    return Agent(name="assistant", model=real_model(), tools=[start_background_job, list_jobs],
                 instructions="You are a personal assistant. Answer briefly. Use tools for background jobs.")


class Run:
    def __init__(self, chat_id, run_id=None):
        self.id, self.chat_id, self.events, self.done = run_id or uuid.uuid4().hex, chat_id, [], False
        self.cond = asyncio.Condition()

    async def emit(self, **ev):
        async with self.cond:
            self.events.append({"i": len(self.events), "t": time.time(), **ev})
            self.cond.notify_all()

    async def stream(self, start=0):
        i = start
        while True:
            async with self.cond:
                await self.cond.wait_for(lambda: len(self.events) > i or self.done)
                batch, finished = self.events[i:], self.done
            for ev in batch:
                yield f"data: {json.dumps(ev, ensure_ascii=False)}\n\n"
            i += len(batch)
            if finished and i >= len(self.events):
                return


def chat_of(chat_id):
    if chat_id not in VM.chats:
        VM.chats[chat_id] = {"lock": asyncio.Lock(), "session": store.DynamoSession(VM.user, chat_id)}
    return VM.chats[chat_id]


async def execute(run, body):
    chat = chat_of(run.chat_id)
    try:
        if chat["lock"].locked():
            await run.emit(type="queued")
        async with chat["lock"]:
            t0 = time.perf_counter()
            await chat["session"].load()
            await run.emit(type="start", boot_id=VM.boot_id, run_id=run.id, context_from=chat["session"].loaded_from,
                           context_items=len(chat["session"].items), load_ms=(time.perf_counter() - t0) * 1000)
            if body.get("tool_units"):
                await run.emit(type="tool", **(await run_unit(body["tool_units"])))
            result = Runner.run_streamed(build_agent(run.chat_id, body), body["message"], session=chat["session"])
            async for ev in result.stream_events():
                if ev.type == "raw_response_event" and ev.data.type == "response.output_text.delta":
                    await run.emit(type="delta", text=ev.data.delta)
                elif ev.type == "run_item_stream_event" and ev.item.type == "tool_call_item":
                    await run.emit(type="tool_call", name=getattr(ev.item.raw_item, "name", "?"))
            await run.emit(type="done", text=str(result.final_output))
    except Exception as e:
        await run.emit(type="error", error=f"{type(e).__name__}: {e}"[:500])
    finally:
        async with run.cond:
            run.done = True
            run.cond.notify_all()


# ---------- jobs and load ----------
async def worker(*args, protect=True, nice=None, limit_mb=None):
    return await asyncio.create_subprocess_exec(
        sys.executable, os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py"), *map(str, args),
        stdout=asyncio.subprocess.PIPE, env={
            **os.environ, "PROTECT": "1" if protect else "0", "NICE": str(nice or ""), "LIMIT_MB": str(limit_mb or "")})


async def run_unit(n):
    t = time.perf_counter()
    p = await worker("unit", n)
    out, _ = await p.communicate()
    return {"wall_ms": (time.perf_counter() - t) * 1000, "work_ms": json.loads(out)["ms"] if out else None}


async def start_job(chat_id, kind, args):
    job = {"job_id": uuid.uuid4().hex[:12], "chat_id": chat_id, "kind": kind, "boot_id": VM.boot_id}
    VM.jobs[job["job_id"]] = job
    VM.active_jobs += 1

    async def body():
        ok = True
        try:
            if kind == "io":
                end = time.time() + args["seconds"]
                while time.time() < end:
                    await asyncio.sleep(min(1, max(0, end - time.time())))
            else:
                p = await worker(kind, *args["argv"])
                await p.communicate()
                ok = p.returncode == 0
        finally:
            VM.active_jobs -= 1
            job["status"] = "done" if ok else "failed"
        await store.put(VM.user, f"JOB#{job['job_id']}", **job)

    job["status"] = "running"
    await store.put(VM.user, f"JOB#{job['job_id']}", **job)
    spawn(body())
    return job


async def load_stream(body):
    """Run n workers and forward their measurements as they are produced."""
    procs = [await worker(*body["argv"], protect=body.get("protect", True), nice=body.get("nice"),
                          limit_mb=body.get("limit_mb")) for _ in range(body.get("n", 1))]
    q = asyncio.Queue()

    async def pump(p):
        async for line in p.stdout:
            await q.put(line.decode().strip())
        await q.put(json.dumps({"t": time.time(), "kind": "exit", "pid": p.pid, "rc": await p.wait()}))
        await q.put(None)

    VM.active_jobs += 1
    pumps, left = [spawn(pump(p)) for p in procs], len(procs)
    try:
        while left:
            line = await q.get()
            if line is None:
                left -= 1
            else:
                yield f"data: {line}\n\n"
    finally:
        VM.active_jobs -= 1
        for p in procs:
            if p.returncode is None:
                p.kill()


def read(path):
    try:
        with open(path) as f:
            return f.read().strip()
    except OSError:
        return None


def snapshot():
    m, c = psutil.virtual_memory(), psutil.cpu_times()
    lag, VM.lag_ms = VM.lag_ms, 0.0
    return {"t": time.time(), "boot_id": VM.boot_id, "online_cpus": read("/sys/devices/system/cpu/online"),
            "affinity": len(os.sched_getaffinity(0)), "mem_total_mb": m.total >> 20, "mem_avail_mb": m.available >> 20,
            "cpu_times": {k: getattr(c, k, 0) for k in ("user", "system", "idle", "iowait", "steal")},
            "loop_lag_ms": lag, "rss_mb": psutil.Process().memory_info().rss >> 20,
            "psi_cpu": read("/proc/pressure/cpu"), "psi_mem": read("/proc/pressure/memory"),
            "cgroup_cpu_max": read("/sys/fs/cgroup/cpu.max"), "cgroup_mem_max": read("/sys/fs/cgroup/memory.max"),
            "runs": sum(not r.done for r in VM.runs.values()), "jobs": VM.active_jobs}


async def monitor(seconds, every):
    end = time.time() + seconds
    while time.time() < end:
        yield f"data: {json.dumps(snapshot())}\n\n"
        await asyncio.sleep(every)


def sse(gen):
    return StreamingResponse(gen, media_type="text/event-stream")


@app.get("/ping")
async def ping():
    busy = VM.active_jobs > 0 or any(not r.done for r in VM.runs.values())
    return {"status": "HealthyBusy" if busy else "Healthy"}


@app.post("/invocations")
async def invocations(request: Request):
    body = json.loads(await request.body())
    r = await invoke(request, body)
    if not isinstance(r, (JSONResponse, StreamingResponse)):
        r = JSONResponse(r)
    # Benchmarks switch this off to measure its effect on the per-session connection limit.
    if body.get("close", True):
        r.headers["connection"] = "close"
    return r


async def invoke(request, body):
    session = request.headers.get(SESSION_HEADER, "local-session")
    if VM.boot_id is None:
        # The caller's trusted backend derives the session id from the authenticated user.
        await first_request(session)
    action = body.get("action", "chat")
    if action == "chat":
        for k in [k for k, r in VM.runs.items() if r.done][:-200]:
            del VM.runs[k]
        rid = body.get("request_id")
        if rid in VM.runs:  # client retry of the same turn: replay, never run twice
            return sse(VM.runs[rid].stream())
        run = Run(body["chat_id"], rid)
        VM.runs[run.id] = run
        spawn(execute(run, body))
        return sse(run.stream())
    if action == "attach":
        run = VM.runs.get(body["run_id"])
        return sse(run.stream(body.get("from", 0))) if run else JSONResponse({"error": "run not in this microVM"})
    if action == "history":
        rows = await store.query(VM.user, f"CHAT#{body['chat_id']}#ITEM#")
        return {"boot_id": VM.boot_id, "items": [json.loads(r["item"]) for r in rows]}
    if action == "list_chats":
        rows = await store.query(VM.user, "META#")
        running = {r.chat_id: r.id for r in VM.runs.values() if not r.done}
        return {"boot_id": VM.boot_id, "chats": [{"chat_id": r["chat_id"], "items": int(r["items"]),
                                                  "running": running.get(r["chat_id"])} for r in rows]}
    if action == "start_job":
        return await start_job(body["chat_id"], body["kind"], body["args"])
    if action == "jobs":
        rows = await store.query(VM.user, "JOB#")
        return {"boot_id": VM.boot_id, "jobs": [{k: r[k] for k in ("job_id", "chat_id", "status", "boot_id")} for r in rows]}
    if action == "load":
        return sse(load_stream(body))
    if action == "monitor":
        return sse(monitor(body["seconds"], body.get("every", 0.25)))
    if action == "stats":
        return snapshot()
    return JSONResponse({"error": f"unknown action {action}"})


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080, log_level="warning")
