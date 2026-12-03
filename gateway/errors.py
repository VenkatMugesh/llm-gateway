class GatewayError(Exception):
    status = 500
    type = "internal_error"

    def __init__(self, message: str, headers: dict[str, str] | None = None):
        super().__init__(message)
        self.message = message
        self.headers = headers or {}


class Unauthenticated(GatewayError):
    status, type = 401, "unauthenticated"

    def __init__(self, message: str):
        super().__init__(message, {"WWW-Authenticate": "Bearer"})


class Forbidden(GatewayError):
    status, type = 403, "forbidden"


class BadRequest(GatewayError):
    status, type = 400, "bad_request"


class RateLimited(GatewayError):
    status, type = 429, "rate_limited"

    def __init__(self, message: str, retry_after: int):
        super().__init__(message, {"Retry-After": str(retry_after)})
        self.retry_after = retry_after


class BadGateway(GatewayError):
    status, type = 502, "bad_gateway"


class ServiceUnavailable(GatewayError):
    status, type = 503, "service_unavailable"

    def __init__(self, message: str, retry_after: int):
        super().__init__(message, {"Retry-After": str(retry_after)})
        self.retry_after = retry_after


class DeadlineExceeded(GatewayError):
    status, type = 504, "deadline_exceeded"
