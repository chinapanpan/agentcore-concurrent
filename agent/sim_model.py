"""Deterministic model for load tests: the real Agents SDK loop runs, only the LLM wait is simulated."""
import asyncio, time, uuid

from agents.items import ModelResponse
from agents.models.interface import Model
from agents.usage import Usage
from openai.types.responses import (Response, ResponseCompletedEvent, ResponseOutputMessage, ResponseOutputText,
                                    ResponseTextDeltaEvent)


class SimModel(Model):
    def __init__(self, ttft_ms=300, tokens=20, gap_ms=20):
        self.ttft, self.tokens, self.gap = ttft_ms / 1000, tokens, gap_ms / 1000

    def _message(self, text):
        return ResponseOutputMessage(id=f"msg_{uuid.uuid4().hex}", type="message", role="assistant", status="completed",
                                     content=[ResponseOutputText(type="output_text", text=text, annotations=[])])

    async def get_response(self, *a, **kw):
        await asyncio.sleep(self.ttft + self.tokens * self.gap)
        return ModelResponse(output=[self._message("tok " * self.tokens)], usage=Usage(), response_id=None)

    async def stream_response(self, *a, **kw):
        await asyncio.sleep(self.ttft)
        for n in range(self.tokens):
            yield ResponseTextDeltaEvent(type="response.output_text.delta", item_id="m", output_index=0, content_index=0,
                                         delta="tok ", sequence_number=n, logprobs=[])
            await asyncio.sleep(self.gap)
        yield ResponseCompletedEvent(type="response.completed", sequence_number=self.tokens, response=Response(
            id=f"resp_{uuid.uuid4().hex}", created_at=time.time(), model="sim", object="response",
            output=[self._message("tok " * self.tokens)], parallel_tool_calls=False, tool_choice="auto", tools=[]))
