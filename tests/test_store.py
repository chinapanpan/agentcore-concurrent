"""Two microVMs (e.g. old one draining, new one started) append to the same chat: nothing lost, order kept.
Needs TABLE_NAME and AWS credentials."""
import asyncio, os, sys, uuid

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../agent"))
from store import DynamoSession


async def main():
    user, a, b = f"test-{uuid.uuid4().hex}", None, None
    a, b = DynamoSession(user, "c"), DynamoSession(user, "c")
    await a.load(), await b.load()

    async def write(s, tag):
        for i in range(10):
            await s.add_items([{"role": "user", "content": f"{tag}{i}"}, {"role": "assistant", "content": f"{tag}{i}!"}])
    await asyncio.gather(write(a, "a"), write(b, "b"))
    got = [i["content"] for i in await DynamoSession(user, "c").get_items()]
    assert len(got) == 40 == len(set(got)), len(got)
    for tag in "ab":
        assert [g for g in got if g[0] == tag] == [x for i in range(10) for x in (f"{tag}{i}", f"{tag}{i}!")]
    assert all(got[i] + "!" == got[i + 1] for i in range(0, 40, 2)), "a turn was split"
    fresh = DynamoSession(user, "c")
    assert (await fresh.pop_item())["content"] == got[-1]
    await fresh.clear_session()
    assert await DynamoSession(user, "c").get_items() == []
    print("PASS concurrent writers: 40/40 items, turns intact")


asyncio.run(main())
