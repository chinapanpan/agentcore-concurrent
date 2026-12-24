"""Minimal SigV4 client for AgentCore Runtime plus helpers shared by the benchmarks."""
import asyncio, hashlib, json, os, time, uuid
from urllib.parse import quote

import aiohttp
import boto3
from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
REGION = os.environ.get("AWS_REGION", "us-west-2")
_creds = boto3.Session().get_credentials()


def arn(name):
    with open(os.path.join(ROOT, "outputs.json")) as f:
        return json.load(f)["AgentCoreConcurrent"][f"Arn{name}"]


def user_session(user):
    """One user -> one runtimeSessionId -> one microVM. Ids must be at least 33 characters."""
    return f"user-{hashlib.sha256(user.encode()).hexdigest()[:40]}"


class Client:
    def __init__(self, runtime):
        self.arn = arn(runtime)
        self.url = f"https://bedrock-agentcore.{REGION}.amazonaws.com/runtimes/{quote(self.arn, safe='')}/invocations?qualifier=DEFAULT"

    async def __aenter__(self):
        self.http = aiohttp.ClientSession(connector=aiohttp.TCPConnector(limit=0),
                                          timeout=aiohttp.ClientTimeout(total=3600, sock_connect=20))
        return self

    async def __aexit__(self, *a):
        await self.http.close()

    async def post(self, session, body):
        data = json.dumps(body).encode()
        req = AWSRequest("POST", self.url, data=data, headers={
            "Content-Type": "application/json", "Accept": "text/event-stream",
            "X-Amzn-Bedrock-AgentCore-Runtime-Session-Id": session})
        SigV4Auth(_creds.get_frozen_credentials(), "bedrock-agentcore", REGION).add_auth(req)
        from yarl import URL
        r = await self.http.post(URL(self.url, encoded=True), data=data, headers=dict(req.headers))
        if r.status != 200:
            text = await r.text()
            r.release()
            raise RuntimeError(f"HTTP {r.status}: {text[:200]}")
        return r

    async def call(self, session, body, retries=0):
        for attempt in range(retries + 1):
            try:
                async with await self.post(session, body) as r:
                    return await r.json(content_type=None)
            except RuntimeError as e:
                if attempt == retries or not any(c in str(e) for c in ("409", "429", "50")):
                    raise
                await asyncio.sleep(0.5 * 2 ** attempt)

    async def events(self, session, body):
        async with await self.post(session, body) as r:
            async for line in r.content:
                if line.startswith(b"data: "):
                    yield time.time(), json.loads(line[6:])

    async def chat(self, session, chat_id, message="hi", **kw):
        """Run one turn; times are client-side milliseconds since the request was sent."""
        out = {"sent": time.time(), "chat": chat_id}
        ms = lambda t: (t - out["sent"]) * 1000
        try:
            async for t, ev in self.events(session, {"action": "chat", "chat_id": chat_id, "message": message, **kw}):
                k = ev["type"]
                if k == "delta":
                    out.setdefault("ttft", ms(t))
                elif k in ("start", "tool", "queued", "tool_call"):
                    out[k] = {**ev, "at": ms(t)}
                elif k in ("done", "error"):
                    out["total"] = ms(t)
                    out["text" if k == "done" else "error"] = ev.get("text") or ev.get("error", "")
            if "total" not in out:
                out["error"] = "stream ended early"
        except Exception as e:
            out["error"] = f"{type(e).__name__}: {e}"[:250]
            out["failed_ms"] = ms(time.time())
        return out


def pct(values, *ps):
    v = sorted(values)
    return [round(v[min(len(v) - 1, int(len(v) * p / 100))], 1) if v else None for p in ps]


def save(name, data):
    path = os.path.join(ROOT, "results", "raw", f"{name}.json")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        json.dump(data, f)
    return path


def new_user(tag):
    return user_session(f"{tag}-{uuid.uuid4().hex}")
