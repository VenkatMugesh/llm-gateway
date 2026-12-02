import groq
from groq import AsyncGroq

from gateway.schemas import ChatRequest
from gateway.providers.base import (
    ProviderReply, ProviderError, ProviderTimeout, ProviderRateLimited,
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
        except groq.APITimeoutError as e:            # must come before APIConnectionError
            raise ProviderTimeout(self.name, "sdk timeout") from e
        except groq.APIConnectionError as e:
            raise ProviderError(self.name, f"connection: {e}") from e
        except groq.RateLimitError as e:
            ra = parse_retry_after(e.response.headers.get("retry-after"))
            raise ProviderRateLimited(self.name, "429", ra) from e
        except (groq.AuthenticationError, groq.PermissionDeniedError,
                groq.NotFoundError) as e:
            raise ProviderConfigError(self.name, f"{e.status_code}") from e
        except groq.APIStatusError as e:             # every other status code
            if e.status_code >= 500:
                raise ProviderError(self.name, f"{e.status_code}") from e
            raise ProviderBadRequest(self.name, f"{e.status_code}: {e.message}") from e

        if not resp.choices or resp.choices[0].message.content is None:
            raise ProviderInvalidResponse(self.name, "no text in response")
        choice = resp.choices[0]
        return ProviderReply(
            text=choice.message.content,
            finish_reason=choice.finish_reason,
            input_tokens=resp.usage.prompt_tokens,
            output_tokens=resp.usage.completion_tokens,
        )
