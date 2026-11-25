import math


class GatewayError(Exception):
    """An error the client sees. Each subclass fixes its status and type."""
    status = 500
    type = "internal_error"

    def __init__(self, message: str, retry_after: float | None = None):
        super().__init__(message)
        self.retry_after = retry_after

    def headers(self) -> dict[str, str]:
        if self.retry_after is None:
            return {}
        return {"Retry-After": str(max(1, math.ceil(self.retry_after)))}


class InvalidRequest(GatewayError):      status, type = 400, "invalid_request"
class Unauthorized(GatewayError):        status, type = 401, "unauthorized"
class Forbidden(GatewayError):           status, type = 403, "forbidden"
class TenantRateLimited(GatewayError):   status, type = 429, "rate_limited"
class BadUpstreamResponse(GatewayError): status, type = 502, "bad_upstream_response"
class Unavailable(GatewayError):         status, type = 503, "unavailable"
class DeadlineExceeded(GatewayError):    status, type = 504, "deadline_exceeded"


# Provider-side errors: raised by adapters, never sent to the client as they are.
class ProviderError(Exception):          """5xx or connection failure."""
class ProviderBadRequest(Exception):     """The provider rejected the request (400)."""
class ProviderRateLimited(Exception):
    def __init__(self, retry_after: float | None = None):
        super().__init__("provider rate limited")
        self.retry_after = retry_after