"""Bearer-token gate for a runtime served over plain HTTP (local Compose, Azure Container Apps).

AgentCore authenticates callers with SigV4 before they reach the app. Outside AgentCore nothing does,
so when ``STRANDLY_RUNTIME_TOKEN`` is set the app refuses every request except ``GET /ping`` without
``Authorization: Bearer <token>``. On a non-AWS platform the token is required: ``build_app`` refuses
to serve without it, so a deployment cannot be exposed unauthenticated by omission.
"""

from __future__ import annotations

import hmac
import os
from typing import Any

RUNTIME_TOKEN_ENV = "STRANDLY_RUNTIME_TOKEN"


class BearerTokenMiddleware:
    """Pure ASGI middleware; constant-time comparison; ``/ping`` stays open for health probes."""

    def __init__(self, app: Any, token: str) -> None:
        self.app = app
        self._expected = f"Bearer {token}".encode()

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope.get("type") != "http" or scope.get("path") == "/ping":
            await self.app(scope, receive, send)
            return
        supplied = dict(scope.get("headers") or []).get(b"authorization", b"")
        if hmac.compare_digest(supplied, self._expected):
            await self.app(scope, receive, send)
            return
        await send({"type": "http.response.start", "status": 401,
                    "headers": [(b"content-type", b"application/json"), (b"www-authenticate", b"Bearer")]})
        await send({"type": "http.response.body", "body": b'{"error":"unauthorized"}'})


def install(app: Any, platform: str) -> None:
    """Add the gate when a token is configured; require one off AWS."""
    token = os.environ.get(RUNTIME_TOKEN_ENV, "").strip()
    if platform != "aws" and not token:
        raise RuntimeError(f"{RUNTIME_TOKEN_ENV} is required when STRANDLY_PLATFORM={platform}")
    if token:
        app.add_middleware(BearerTokenMiddleware, token=token)
