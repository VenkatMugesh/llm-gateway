import groq
from groq import AsyncGroq

from gateway.schemas import ChatRequest
from gateway.providers.base import (
    Delta, Done, ProviderReply, ProviderError, ProviderTimeout, ProviderRateLimited,
    ProviderBadRequest, ProviderConfigError, ProviderInvalidResponse,
)


def parse_retry_after(value: str | None) -> float | None:
    if value is None:
        return None
    try:
        seconds = float(value)
    except ValueError:          # HTTP-date form, or garbage
        return None
    return seconds if seconds >= 0 else None


class GroqProvider:
    def __init__(self, name: str, model_id: str, client: AsyncGroq,
                 price_in: float, price_out: float):
        self.name = name
        self.model_id = model_id
        self.client = client            # one shared client, created at startup
        self.price_in = price_in
        self.price_out = price_out

    async def complete(self, req: ChatRequest) -> ProviderReply:
        try:
            resp = await self.client.chat.completions.create(
                model=self.model_id,
                messages=[m.model_dump() for m in req.messages],
                max_tokens=req.max_tokens,
            )
        except groq.APIError as e:
            raise self._map(e) from e

        if not resp.choices or resp.choices[0].message.content is None:
            raise ProviderInvalidResponse(self.name, "no text in response")
        choice = resp.choices[0]
        return ProviderReply(
            text=choice.message.content,
            finish_reason=choice.finish_reason,
            input_tokens=resp.usage.prompt_tokens,
            output_tokens=resp.usage.completion_tokens,
        )

    def _map(self, e: groq.APIError) -> Exception:
        """One place for SDK error -> gateway error. Order: subclass before parent."""
        if isinstance(e, groq.APITimeoutError):
            return ProviderTimeout(self.name, "sdk timeout")
        if isinstance(e, groq.APIConnectionError):
            return ProviderError(self.name, f"connection: {e}")
        if isinstance(e, groq.RateLimitError):
            return ProviderRateLimited(self.name, "429",
                                       parse_retry_after(e.response.headers.get("retry-after")))
        if isinstance(e, (groq.AuthenticationError, groq.PermissionDeniedError, groq.NotFoundError)):
            return ProviderConfigError(self.name, f"{e.status_code}")
        if isinstance(e, groq.APIStatusError):
            if e.status_code >= 500:
                return ProviderError(self.name, f"{e.status_code}")
            return ProviderBadRequest(self.name, f"{e.status_code}: {e.message}")
        return ProviderError(self.name, f"sdk error: {e}")      # e.g. a broken stream body

    async def stream(self, req: ChatRequest):
        try:
            chunks = await self.client.chat.completions.create(
                model=self.model_id,
                messages=[m.model_dump() for m in req.messages],
                max_tokens=req.max_tokens,
                stream=True,
            )
        except groq.APIError as e:                     # status errors arrive here, before any chunk
            raise self._map(e) from e

        finish, usage = "stop", None
        try:
            async for chunk in chunks:
                if chunk.x_groq is not None and chunk.x_groq.error:
                    raise ProviderError(self.name, f"stream error: {chunk.x_groq.error}")
                if chunk.choices:
                    choice = chunk.choices[0]
                    if choice.delta.content:
                        yield Delta(choice.delta.content)
                    if choice.finish_reason:
                        finish = choice.finish_reason
                u = chunk.usage or (chunk.x_groq.usage if chunk.x_groq else None)
                if u is not None:
                    usage = u
        except groq.APIError as e:
            raise self._map(e) from e
        finally:
            await chunks.close()                        # stop reading from Groq if we stop early
        yield Done(finish, usage.prompt_tokens if usage else None,
                   usage.completion_tokens if usage else None)
