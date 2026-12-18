"""Serve the Maintainer Portal on your machine: the built web app plus the dashboard API, one port.

On AWS the portal is a static site behind CloudFront and the API is a Lambda behind API Gateway with
a Cognito authorizer. Here one small ASGI app serves the same built bundle (``PORTAL_DIST``) and turns
each ``/api/*`` request into the HTTP API v2 event the Lambda expects, calling the same ``route()``.

There is no sign-in: the server holds the runtime token and lets anyone who can reach its port launch
agent runs, so publish it on loopback only (the Compose file does). ``/api/schedules*`` goes to the
schedules API handler (``STRANDLY_SCHEDULES_TABLE``); its caller is the operator, as for a direct
Lambda invoke on AWS.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parent))

import handler  # noqa: E402  (the Lambda module, imported as a sibling)
from starlette.applications import Starlette  # noqa: E402
from starlette.concurrency import run_in_threadpool  # noqa: E402
from starlette.requests import Request  # noqa: E402
from starlette.responses import JSONResponse, Response  # noqa: E402
from starlette.routing import Mount, Route  # noqa: E402
from starlette.staticfiles import StaticFiles  # noqa: E402

DIST_ENV = "PORTAL_DIST"
IDENTITY_ENV = {
    "agentLogin": "STRANDLY_PORTAL_AGENT_LOGIN",
    "maintainersOrg": "STRANDLY_PORTAL_MAINTAINERS_ORG",
    "maintainersTeamSlug": "STRANDLY_PORTAL_MAINTAINERS_TEAM",
}


def _identity() -> dict[str, Any]:
    identity: dict[str, Any] = {key: os.environ.get(env, "") for key, env in IDENTITY_ENV.items()}
    orgs = os.environ.get("STRANDLY_PORTAL_GITHUB_ORGS", "")
    identity["githubOrgs"] = [org.strip() for org in orgs.split(",") if org.strip()]
    return identity


async def config_json(request: Request) -> Response:
    """The runtime config the bundle fetches: live data from this origin, no Cognito."""
    origin = str(request.base_url).rstrip("/")
    return JSONResponse(
        {"dataSource": "live", "apiBase": origin, "portalIdentity": _identity()},
        headers={"cache-control": "no-store"},
    )


def _event(request: Request, path: str, body: bytes) -> dict[str, Any]:
    method = request.method.upper()
    parts = [part for part in path.split("/") if part]
    # API Gateway resolves the {id} of /api/sessions/{id} and hands it over as a path parameter.
    params = {"id": parts[2]} if len(parts) == 3 and parts[:2] == ["api", "sessions"] else None
    return {
        "version": "2.0",
        "rawPath": path,
        "headers": {key.lower(): value for key, value in request.headers.items()},
        "pathParameters": params,
        "queryStringParameters": dict(request.query_params) or None,
        "body": body.decode() if body else None,
        "isBase64Encoded": False,
        "requestContext": {"http": {"method": method, "path": path}},
    }


async def api(request: Request) -> Response:
    path = request.url.path
    event = _event(request, path, await request.body())
    target = handler.lambda_handler
    if path.rstrip("/").startswith("/api/schedules"):
        if not os.environ.get("STRANDLY_SCHEDULES_TABLE"):
            return JSONResponse({"error": "scheduled jobs are off: set STRANDLY_SCHEDULES_TABLE"}, status_code=501)
        from strandly.ops.lambdas.schedules_api import handler as schedules

        target = schedules.lambda_handler
    try:
        result = await run_in_threadpool(target, event, None)
    except Exception as exc:  # noqa: BLE001 - surface the failure to the browser, not a bare 500
        return JSONResponse({"error": f"{type(exc).__name__}: {exc}"}, status_code=502)
    return Response(
        result["body"],
        status_code=int(result["statusCode"]),
        media_type=result["headers"].get("content-type", "application/json"),
        headers={"cache-control": "no-store"},
    )


def build_app(dist: str | None = None) -> Starlette:
    root = Path(dist or os.environ.get(DIST_ENV, "/portal"))
    routes: list[Any] = [
        Route("/config.json", config_json),
        Route("/api/{rest:path}", api, methods=["GET", "POST", "PATCH", "PUT", "DELETE"]),
    ]
    if (root / "index.html").is_file():
        routes.append(Mount("/", StaticFiles(directory=root, html=True)))
    else:
        async def missing(_: Request) -> Response:
            return JSONResponse(
                {"error": f"no built portal in {root}: run `python build.py web` first"}, status_code=503
            )

        routes.append(Route("/", missing))
    return Starlette(routes=routes)


app = build_app()


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", "8081")))  # noqa: S104
