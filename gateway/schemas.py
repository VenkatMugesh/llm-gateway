from typing import Literal
from pydantic import BaseModel, Field


class Message(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str


class ChatRequest(BaseModel):
    model: str                                   # alias, e.g. "fast"
    messages: list[Message] = Field(min_length=1)
    max_tokens: int = Field(default=256, ge=1, le=4096)
    stream: bool = False
    cache: Literal["off", "exact", "semantic"] = "off"   # opt-in: some calls want a fresh answer
