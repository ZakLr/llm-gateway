"""Exception types shared by the gateway layers."""

from __future__ import annotations


class GatewayError(Exception):
    """An error returned to the client with an HTTP status."""

    def __init__(
        self, status: int, code: str, message: str, headers: dict[str, str] | None = None
    ) -> None:
        super().__init__(message)
        self.status = status
        self.code = code
        self.message = message
        self.headers = headers or {}


class UpstreamError(Exception):
    """A failed call to one provider. Retriable unless it is a client-side 4xx."""

    def __init__(self, reason: str, status: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.status = status

    @property
    def retriable(self) -> bool:
        return self.status is None or self.status == 429 or self.status >= 500
