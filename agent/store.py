"""DynamoDB-backed chat history implementing the OpenAI Agents SDK Session protocol.

Layout: pk = USER#<user>
  sk = CHAT#<chat>#ITEM#<seq>   one conversation item
  sk = META#<chat>              title / updated_at
  sk = JOB#<job>                background job status
"""
import asyncio, json, os, time
from concurrent.futures import ThreadPoolExecutor

import boto3
from boto3.dynamodb.conditions import Key
from botocore.config import Config
from botocore.exceptions import ClientError

_pool = ThreadPoolExecutor(64, thread_name_prefix="ddb")
_table = None


def table():
    global _table
    if _table is None:
        _table = boto3.resource("dynamodb", config=Config(
            max_pool_connections=64, retries={"mode": "adaptive", "max_attempts": 8},
        )).Table(os.environ["TABLE_NAME"])
    return _table


async def io(fn, *a, **kw):
    return await asyncio.get_running_loop().run_in_executor(_pool, lambda: fn(*a, **kw))


async def query(user, prefix):
    def run():
        out, start = [], {}
        while True:
            r = table().query(KeyConditionExpression=Key("pk").eq(f"USER#{user}") & Key("sk").begins_with(prefix),
                              ConsistentRead=True, **start)
            out += r["Items"]
            if "LastEvaluatedKey" not in r:
                return out
            start = {"ExclusiveStartKey": r["LastEvaluatedKey"]}
    return await io(run)


async def put(user, sk, **attrs):
    await io(table().put_item, Item={"pk": f"USER#{user}", "sk": sk, "updated_at": int(time.time()), **attrs})


class DynamoSession:
    """Memory is a write-through cache; DynamoDB is the source of truth."""
    session_settings = None

    def __init__(self, user, chat):
        self.user, self.chat, self.session_id = user, chat, f"{user}/{chat}"
        self.items, self.next_seq = None, 0
        self.loaded_from = None

    async def load(self):
        if self.items is None:
            rows = await query(self.user, f"CHAT#{self.chat}#ITEM#")
            self.items = [(int(r["sk"].rsplit("#", 1)[1]), json.loads(r["item"])) for r in rows]
            self.next_seq = self.items[-1][0] + 1 if self.items else 0
            self.loaded_from = "dynamodb" if rows else "new"
        else:
            self.loaded_from = "memory"

    async def get_items(self, limit=None):
        if self.items is None:
            await self.load()
        items = [i for _, i in self.items]
        return items[-limit:] if limit else items

    async def add_items(self, items):
        if not items:
            return
        if self.items is None:
            await self.load()
        for attempt in range(5):
            batch = [(self.next_seq + n, i) for n, i in enumerate(items)]
            try:
                for k in range(0, len(batch), 100):
                    await io(table().meta.client.transact_write_items, TransactItems=[{"Put": {
                        "TableName": table().name,
                        "Item": {"pk": f"USER#{self.user}", "sk": f"CHAT#{self.chat}#ITEM#{s:010d}",
                                 "item": json.dumps(i, ensure_ascii=False)},
                        "ConditionExpression": "attribute_not_exists(pk)"}} for s, i in batch[k:k + 100]])
                break
            except ClientError as e:
                # Another writer (e.g. an old microVM still draining) took this seq: reload, then append.
                if e.response["Error"]["Code"] != "TransactionCanceledException" or attempt == 4:
                    raise
                self.items = None
                await self.load()
        self.items += batch
        self.next_seq = batch[-1][0] + 1
        await put(self.user, f"META#{self.chat}", chat_id=self.chat, items=self.next_seq)

    async def pop_item(self):
        if self.items is None:
            await self.load()
        if not self.items:
            return None
        seq, item = self.items.pop()
        await io(table().delete_item, Key={"pk": f"USER#{self.user}", "sk": f"CHAT#{self.chat}#ITEM#{seq:010d}"})
        return item

    async def clear_session(self):
        while await self.pop_item() is not None:
            pass
