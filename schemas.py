from typing import Literal

from pydantic import BaseModel, Field


class Message(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str = Field(min_length=1)


class ChatRequest(BaseModel):
    model: str                                   # an alias, e.g. "fast"
    messages: list[Message] = Field(min_length=1)
    max_tokens: int = Field(default=512, gt=0, le=4096)
    stream: bool = False
    cache: bool = False                          # opt-in exact-match cache


class Usage(BaseModel):
    input_tokens: int
    output_tokens: int


class ChatResponse(BaseModel):
    id: str
    model: str                                   # the alias the client asked for
    served_by: str                               # the provider that answered
    content: str
    finish_reason: str                           # "stop" or "length" (Day 4)
    usage: Usage
    cost_usd: float
    cached: bool