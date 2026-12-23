"""Platform-neutral **sandbox** server: a shell and a filesystem over plain HTTP.

The AgentCore sandbox (``sandbox_main.py``) is reached with ``InvokeAgentRuntimeCommand``. The
``local`` (Docker Compose) and ``azure`` (Container Apps) platforms have no AgentCore, so this is the
same box behind five HTTP endpoints, driven by ``strandly.sandbox.http.HttpSandbox``:

* ``GET /ping`` - the workspace and tool inventory (like ``sandbox_main``'s answer).
* ``POST /sessions/{sid}/wake`` - create ``<WORKSPACE>/<sid>``; carries the git credential and
  presigned attachment URLs in the JSON body (never in a command: commands get logged).
* ``POST /sessions/{sid}/exec`` - ``{"command", "timeout", "cwd", "env"}``; streams NDJSON:
  ``{"stream": "stdout"|"stderr", "data"}`` records, ``{"hb": 1}`` keepalives, then one
  ``{"exit_code", "timed_out"}`` record. Dropping the connection kills the command's process group.
* ``DELETE /sessions/{sid}`` - remove the session directory.
* An idle-TTL reaper (``STRANDLY_SANDBOX_SESSION_TTL_S``, default 5 days) deletes sessions nobody
  has touched, replacing the EventBridge schedule AgentCore uses.

Every request needs ``Authorization: Bearer <STRANDLY_SANDBOX_TOKEN>`` (constant-time compare); the
server refuses to start without a token. The token is removed from this process's environment at
startup and from every command's environment, so the model's shell cannot read it.

**Isolation is weaker than AgentCore's.** There each session is its own VM. Here all sessions share
one container, one uid, one ``$HOME`` and one network namespace: they are separated only by working
directory and process group, which stops accidents, not an adversary (a command can ``cd ../other``,
read another session's files, or signal its processes). Run the container as an unprivileged user
(``Dockerfile.sandbox-http`` does), give it no credentials of its own, and add network policy
(egress rules / a private network) where the model's shell must not reach internal services. One
server per trust boundary.

Like ``sandbox_main.py`` this imports nothing from the Strandly harness: no agent secrets, no Strands
SDK. Its constants mirror ``strandly.core.constants`` and ``tests/sandbox/test_http_sandbox.py``
pins the mirror.
"""

from __future__ import annotations

import asyncio
import codecs
import contextlib
import hmac
import http.client
import json
import os
import re
import shutil
import signal
import ssl
import sys
import time
import urllib.parse
from typing import Any

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import JSONResponse, Response, StreamingResponse
from starlette.routing import Route

TOKEN_ENV = "STRANDLY_SANDBOX_TOKEN"
WORKSPACE_ENV = "STRANDLY_SANDBOX_WORKSPACE"
TTL_ENV = "STRANDLY_SANDBOX_SESSION_TTL_S"
PORT_ENV = "STRANDLY_SANDBOX_PORT"
#: Presigned URLs are https in production; a dev object store (MinIO) may be http.
ALLOW_HTTP_DOWNLOADS_ENV = "STRANDLY_SANDBOX_ALLOW_HTTP_DOWNLOADS"

DEFAULT_WORKSPACE = "/mnt/workspace"
#: Mirrors ``SANDBOX_SESSION_TTL_SECONDS`` (5 days).
DEFAULT_SESSION_TTL_S = 5 * 24 * 3600
#: Mirrors ``SANDBOX_COMMAND_TIMEOUT_{MIN,MAX,DEFAULT}``.
TIMEOUT_MIN, TIMEOUT_MAX, TIMEOUT_DEFAULT = 1, 3600, 1800
#: Same cap as ``SANDBOX_MAX_CONCURRENT_COMMANDS`` on the AgentCore adapter.
MAX_CONCURRENT_COMMANDS = 64
#: Seconds of output silence before a ``{"hb": 1}`` record (cloud ingress idle timeouts are ~4 min).
HEARTBEAT_SECONDS = 15.0
#: How long, after the command's own process exits, to wait for pipe EOF: a backgrounded child that
#: inherited stdout would otherwise hold the stream open forever.
DRAIN_SECONDS = 0.5

SESSION_ID = re.compile(r"[a-z0-9-]{1,128}")
#: Names in the workspace root that are not sessions (``uploads`` is where attachments land).
RESERVED_SESSION_IDS = frozenset({"uploads"})
#: Marker file in a session dir: the reaper only ever deletes directories carrying it, and its mtime
#: is the session's last activity (so idle time survives a server restart).
MARKER = ".strandly-session"

EXPECTED_TOOLS = ("bash", "git", "tar", "base64", "rg", "python3", "uv", "node", "aws")

# Wake payload keys, mirrored from sandbox_main.py / strandly.core.constants.
GIT_CREDENTIAL_KEY = "gitCredential"
GIT_CREDENTIAL_STATUS_KEY = "gitCredentialStatus"
GIT_CREDENTIAL_WRITTEN = "written"
GIT_CREDENTIALS_FILE = ".git-credentials"
DOWNLOADS_KEY = "downloads"
DOWNLOADS_STATUS_KEY = "downloadsStatus"
DOWNLOAD_OK = "ok"
DOWNLOAD_SECONDS = 60
_DOWNLOAD_TOKEN = re.compile(r"[0-9a-f]{32}")
_MAX_DOWNLOADS = 20
_ENV_KEY = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


# ---- wake helpers (copied from sandbox_main.py: that module needs bedrock_agentcore) -------------


def configure_git_credential(token: str) -> str:
    """Write ``~/.git-credentials`` (mode 0600). Never raises; returns ``"written"`` or ``"failed: <Type>"``.

    ``$HOME`` is shared by every session on this server, so the credential is too: one sandbox
    git token per server, exactly as one per runtime on AgentCore.
    """
    path = os.path.join(os.path.expanduser("~"), GIT_CREDENTIALS_FILE)
    previous = os.umask(0o077)
    try:
        with open(path, "w", encoding="utf-8") as handle:
            handle.write(f"https://x-access-token:{token}@github.com\n")
        os.chmod(path, 0o600)
    except OSError as e:
        return f"failed: {type(e).__name__}"
    finally:
        os.umask(previous)
    return GIT_CREDENTIAL_WRITTEN


def _download(url: str, path: str, size: int, *, allow_http: bool) -> str:
    """Fetch ``url`` to ``path`` if it is exactly ``size`` bytes, atomically. Never raises or names the URL."""
    import secrets

    deadline = time.monotonic() + DOWNLOAD_SECONDS
    part = f"{path}.strandly-{secrets.token_hex(6)}.part"
    parts = urllib.parse.urlsplit(url)
    target = parts.path + (f"?{parts.query}" if parts.query else "")
    error = "failed: no attempt"
    for attempt in range(3):
        if attempt:
            time.sleep(min(0.5 * 2**attempt, max(deadline - time.monotonic() - 1, 0)))
        if deadline - time.monotonic() <= 1:
            break
        timeout = min(deadline - time.monotonic(), 15)
        connection: http.client.HTTPConnection
        if parts.scheme == "http" and allow_http:
            connection = http.client.HTTPConnection(parts.hostname or "", parts.port, timeout=timeout)
        else:
            connection = http.client.HTTPSConnection(
                parts.hostname or "", parts.port, timeout=timeout, context=ssl.create_default_context()
            )
        try:
            os.makedirs(os.path.dirname(path), exist_ok=True)
            connection.connect()
            sock = connection.sock
            connection.request("GET", target)
            response = connection.getresponse()
            if response.status != 200:
                error = f"failed: HTTP {response.status}"
                if response.status < 500 and response.status != 429:
                    break
                continue
            fd = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o644)
            with os.fdopen(fd, "wb") as out:
                got = 0
                while not response.isclosed():
                    left = deadline - time.monotonic()
                    if left <= 0:
                        return f"failed: timed out after {DOWNLOAD_SECONDS} s"
                    sock.settimeout(min(left, 15))
                    chunk = response.read1(1 << 16)
                    if not chunk:
                        break
                    got += len(chunk)
                    if got > size:
                        return "failed: larger than the upload"
                    out.write(chunk)
            if got != size:
                return f"failed: got {got} bytes, expected {size}"
            os.replace(part, path)
            return DOWNLOAD_OK
        except Exception as e:  # noqa: BLE001 - socket, TLS and http.client errors: name only
            error = f"failed: {type(e).__name__}"
        finally:
            connection.close()
            with contextlib.suppress(OSError):
                os.remove(part)
    return error


def download_files(files: Any, workspace: str, *, allow_http: bool = False) -> dict[str, dict[str, Any]]:
    """Download each ``{token, url, path, size}`` under ``<workspace>/uploads/``, in parallel.

    Returns ``{token: {"status": "ok" | "failed: <reason>", "seconds": float}}``. Never raises.
    """
    from concurrent.futures import ThreadPoolExecutor

    uploads = os.path.join(workspace, "uploads") + os.sep
    schemes = ("https://", "http://") if allow_http else ("https://",)
    valid: list[dict[str, Any]] = []
    status: dict[str, dict[str, Any]] = {}
    for item in files if isinstance(files, list) else []:
        token = item.get("token") if isinstance(item, dict) else None
        if not (isinstance(token, str) and _DOWNLOAD_TOKEN.fullmatch(token)):
            continue
        url, path, size = item.get("url"), item.get("path"), item.get("size")
        if len(valid) >= _MAX_DOWNLOADS:
            status[token] = {"status": "failed: too many files", "seconds": 0.0}
        elif not (isinstance(url, str) and url.startswith(schemes)):
            status[token] = {"status": "failed: invalid URL", "seconds": 0.0}
        elif not (isinstance(path, str) and path.startswith(uploads) and os.path.normpath(path) == path
                  and "\0" not in path):
            status[token] = {"status": "failed: invalid path", "seconds": 0.0}
        elif isinstance(size, bool) or not isinstance(size, int) or size < 1:
            status[token] = {"status": "failed: invalid size", "seconds": 0.0}
        else:
            valid.append(item)

    def run(item: dict[str, Any]) -> None:
        began = time.monotonic()
        result = _download(item["url"], item["path"], item["size"], allow_http=allow_http)
        status[item["token"]] = {"status": result, "seconds": round(time.monotonic() - began, 3)}

    if valid:
        with ThreadPoolExecutor(max_workers=len(valid)) as pool:
            list(pool.map(run, valid))
    return status


# ---- the server ------------------------------------------------------------------------------------


class SandboxServer:
    """Server state: the workspace, the token, and which commands are running in which session."""

    def __init__(
        self, *, token: str, workspace: str = DEFAULT_WORKSPACE, ttl_s: float = DEFAULT_SESSION_TTL_S,
        allow_http_downloads: bool = False,
    ) -> None:
        if not token:
            raise ValueError(f"{TOKEN_ENV} is required: the sandbox executes arbitrary commands")
        self.token = token.encode()
        self.workspace = os.path.abspath(workspace)
        self.ttl_s = ttl_s
        self.allow_http_downloads = allow_http_downloads
        #: The environment every command gets: ours, without the bearer token.
        self.command_env = {k: v for k, v in os.environ.items() if k != TOKEN_ENV}
        #: sid -> process-group ids of its running commands (single event loop: no lock needed).
        self.running: dict[str, set[int]] = {}
        self.woken_once = False

    def session_dir(self, sid: str) -> str:
        return os.path.join(self.workspace, sid)

    def touch(self, sid: str) -> None:
        """Mark the session active now. Best-effort."""
        with contextlib.suppress(OSError):
            os.utime(os.path.join(self.session_dir(sid), MARKER))

    def reap_once(self, now: float | None = None) -> list[str]:
        """Delete sessions idle longer than the TTL with no running command; returns their ids."""
        now = time.time() if now is None else now
        reaped: list[str] = []
        try:
            names = os.listdir(self.workspace)
        except OSError:
            return reaped
        for name in names:
            if not SESSION_ID.fullmatch(name) or name in RESERVED_SESSION_IDS or self.running.get(name):
                continue
            directory = self.session_dir(name)
            try:
                idle = now - os.stat(os.path.join(directory, MARKER)).st_mtime
            except OSError:
                continue  # not a session of ours (no marker)
            if idle > self.ttl_s and not os.path.islink(directory):
                shutil.rmtree(directory, ignore_errors=True)
                reaped.append(name)
        return reaped

    def kill_session(self, sid: str) -> None:
        for pgid in list(self.running.get(sid, ())):
            _kill_group(pgid)


def _kill_group(pgid: int, sig: int = signal.SIGKILL) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, sig)


def _clamp(timeout: Any) -> int:
    try:
        seconds = TIMEOUT_DEFAULT if timeout is None else int(timeout)
    except (TypeError, ValueError):
        seconds = TIMEOUT_DEFAULT
    return max(TIMEOUT_MIN, min(TIMEOUT_MAX, seconds))


def _error(status: int, message: str) -> JSONResponse:
    return JSONResponse({"error": message}, status_code=status)


class _Auth:
    """ASGI middleware: ``Authorization: Bearer <token>`` on everything, compared in constant time."""

    def __init__(self, app: Any, server: SandboxServer) -> None:
        self.app, self.server = app, server

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "http":
            header = dict(scope["headers"]).get(b"authorization", b"")
            scheme, _, supplied = header.partition(b" ")
            if scheme.lower() != b"bearer" or not hmac.compare_digest(supplied.strip(), self.server.token):
                await Response("unauthorized", status_code=401, headers={"WWW-Authenticate": "Bearer"})(
                    scope, receive, send
                )
                return
        await self.app(scope, receive, send)


def _workspace_status(workspace: str) -> dict[str, Any]:
    tools = {name: shutil.which(name) for name in EXPECTED_TOOLS}
    status: dict[str, Any] = {
        "workspace": workspace,
        "workspaceReady": os.path.isdir(workspace) and os.access(workspace, os.W_OK),
        "tools": {name: bool(path) for name, path in tools.items()},
        "missingTools": sorted(name for name, path in tools.items() if not path),
    }
    with contextlib.suppress(OSError):
        st = os.statvfs(workspace)
        status["workspaceCapacityBytes"] = st.f_blocks * st.f_frsize
        status["workspaceFreeBytes"] = st.f_bavail * st.f_frsize
    return status


def create_app(server: SandboxServer) -> Starlette:
    """The ASGI app over ``server``. The reaper runs for the app's lifespan."""

    def valid_sid(request: Request) -> str | None:
        sid = request.path_params["sid"]
        return sid if SESSION_ID.fullmatch(sid) and sid not in RESERVED_SESSION_IDS else None

    async def ping(request: Request) -> Response:
        return JSONResponse({"status": "ok", **_workspace_status(server.workspace)})

    async def wake(request: Request) -> Response:
        sid = valid_sid(request)
        if sid is None:
            return _error(400, "invalid session id")
        try:
            payload = await request.json()
        except ValueError:
            payload = {}
        payload = payload if isinstance(payload, dict) else {}
        directory = server.session_dir(sid)
        try:
            os.makedirs(directory, exist_ok=True)
            marker = os.path.join(directory, MARKER)
            fresh = not os.path.exists(marker)
            with open(marker, "a"):
                pass
            os.utime(marker)
        except OSError as e:
            return JSONResponse(
                {"status": "degraded", "error": f"{type(e).__name__}: {e}", "workspace": server.workspace},
                status_code=503,
            )
        response: dict[str, Any] = {
            "status": "ready",
            "fresh": fresh,
            "sessionDir": directory,
            **_workspace_status(server.workspace),
        }
        token = payload.get(GIT_CREDENTIAL_KEY)
        if isinstance(token, str) and token:
            response[GIT_CREDENTIAL_STATUS_KEY] = configure_git_credential(token)
        if DOWNLOADS_KEY in payload:
            try:
                response[DOWNLOADS_STATUS_KEY] = await asyncio.to_thread(
                    download_files, payload[DOWNLOADS_KEY], server.workspace,
                    allow_http=server.allow_http_downloads,
                )
            except Exception as e:  # noqa: BLE001 - the wake must still answer
                response[DOWNLOADS_STATUS_KEY] = {"error": f"failed: {type(e).__name__}"}
        return JSONResponse(response)

    async def delete(request: Request) -> Response:
        sid = valid_sid(request)
        if sid is None:
            return _error(400, "invalid session id")
        server.kill_session(sid)
        directory = server.session_dir(sid)
        existed = os.path.exists(os.path.join(directory, MARKER)) and not os.path.islink(directory)
        if existed:
            await asyncio.to_thread(shutil.rmtree, directory, True)
        return JSONResponse({"deleted": existed})

    async def exec_(request: Request) -> Response:
        sid = valid_sid(request)
        if sid is None:
            return _error(400, "invalid session id")
        try:
            body = await request.json()
        except ValueError:
            return _error(400, "body must be JSON")
        command = body.get("command") if isinstance(body, dict) else None
        if not isinstance(command, str) or not command or "\0" in command:
            return _error(400, "command must be a non-empty string")
        directory = server.session_dir(sid)
        if not os.path.exists(os.path.join(directory, MARKER)):
            return _error(404, "session not found: wake it first")
        cwd = body.get("cwd")
        if cwd is None:
            cwd = directory
        elif not isinstance(cwd, str) or "\0" in cwd:
            return _error(400, "cwd must be a string")
        else:
            cwd = os.path.normpath(os.path.join(directory, cwd))
        if not os.path.isdir(cwd):
            return _error(400, f"cwd does not exist: {cwd}")
        env = dict(server.command_env)
        extra = body.get("env") or {}
        if not isinstance(extra, dict) or not all(
            isinstance(k, str) and _ENV_KEY.fullmatch(k) and isinstance(v, str) and k != TOKEN_ENV
            for k, v in extra.items()
        ):
            return _error(400, "env must map valid names to strings")
        env.update(extra)
        if len(server.running.get(sid, ())) >= MAX_CONCURRENT_COMMANDS:
            return _error(429, f"{MAX_CONCURRENT_COMMANDS} commands are already running in this session")
        timeout = _clamp(body.get("timeout"))
        server.touch(sid)
        return StreamingResponse(
            _run(server, sid, command, cwd, env, timeout), media_type="application/x-ndjson"
        )

    routes = [
        Route("/ping", ping, methods=["GET"]),
        Route("/sessions/{sid}/wake", wake, methods=["POST"]),
        Route("/sessions/{sid}/exec", exec_, methods=["POST"]),
        Route("/sessions/{sid}", delete, methods=["DELETE"]),
    ]

    async def reaper() -> None:
        interval = max(1.0, min(300.0, server.ttl_s / 4))
        while True:
            await asyncio.sleep(interval)
            with contextlib.suppress(Exception):
                await asyncio.to_thread(server.reap_once)

    @contextlib.asynccontextmanager
    async def lifespan(_app: Starlette) -> Any:
        with contextlib.suppress(OSError):
            os.makedirs(server.workspace, exist_ok=True)
        task = asyncio.create_task(reaper())
        try:
            yield
        finally:
            task.cancel()

    return Starlette(routes=routes, middleware=[Middleware(_Auth, server=server)], lifespan=lifespan)


def _record(**fields: Any) -> bytes:
    return json.dumps(fields, ensure_ascii=False).encode() + b"\n"


async def _run(
    server: SandboxServer, sid: str, command: str, cwd: str, env: dict[str, str], timeout: int
) -> Any:
    """Run ``bash -c command`` in its own process group; yield NDJSON records. See the module docstring."""
    queue: asyncio.Queue[bytes | None] = asyncio.Queue()
    try:
        proc = await asyncio.create_subprocess_exec(
            "/bin/bash", "-c", command, cwd=cwd, env=env,
            stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE,
            start_new_session=True,  # pgid == pid: one kill takes the command and its children
        )
    except OSError as e:
        yield _record(stream="stderr", data=f"could not start the command: {e}\n")
        yield _record(exit_code=126, timed_out=False)
        return
    pgid = proc.pid
    server.running.setdefault(sid, set()).add(pgid)

    async def pump(stream: asyncio.StreamReader, name: str) -> None:
        decoder = codecs.getincrementaldecoder("utf-8")("replace")
        while chunk := await stream.read(65536):
            if text := decoder.decode(chunk):
                queue.put_nowait(_record(stream=name, data=text))
        if text := decoder.decode(b"", final=True):
            queue.put_nowait(_record(stream=name, data=text))

    async def supervise() -> None:
        assert proc.stdout and proc.stderr
        readers = [asyncio.create_task(pump(proc.stdout, "stdout")), asyncio.create_task(pump(proc.stderr, "stderr"))]
        timed_out = False
        try:
            try:
                await asyncio.wait_for(proc.wait(), timeout)
            except asyncio.TimeoutError:
                timed_out = True
                _kill_group(pgid)
                await proc.wait()
            await asyncio.wait(readers, timeout=DRAIN_SECONDS)
        finally:
            for reader in readers:
                reader.cancel()
        code = proc.returncode if proc.returncode is not None else -1
        if timed_out:
            code = 124
        elif code < 0:
            code = 128 - code  # killed by signal N -> 128+N, the shell's convention
        queue.put_nowait(_record(exit_code=code, timed_out=timed_out))
        queue.put_nowait(None)

    supervisor = asyncio.create_task(supervise())
    try:
        while True:
            try:
                item = await asyncio.wait_for(queue.get(), HEARTBEAT_SECONDS)
            except asyncio.TimeoutError:
                yield _record(hb=1)
                continue
            if item is None:
                return
            yield item
    finally:
        # Finished, timed out, or the client went away (cancel / disconnect): nothing of an
        # abandoned command is left running. A finished command's backgrounded children are not
        # killed here (they were the command's own doing); a disconnect takes the whole group.
        if proc.returncode is None:
            _kill_group(pgid)
        supervisor.cancel()
        with contextlib.suppress(asyncio.CancelledError, Exception):
            await supervisor
        server.running.get(sid, set()).discard(pgid)
        server.touch(sid)


def serve() -> None:
    """Entrypoint: read the environment, drop the token from it, run uvicorn on ``$STRANDLY_SANDBOX_PORT`` (8080)."""
    import uvicorn

    token = os.environ.get(TOKEN_ENV, "")
    if not token:
        sys.exit(f"refusing to start: {TOKEN_ENV} is not set (this server runs arbitrary commands)")
    server = SandboxServer(
        token=token,
        workspace=os.environ.get(WORKSPACE_ENV, DEFAULT_WORKSPACE),
        ttl_s=float(os.environ.get(TTL_ENV, DEFAULT_SESSION_TTL_S)),
        allow_http_downloads=os.environ.get(ALLOW_HTTP_DOWNLOADS_ENV, "") == "1",
    )
    os.environ.pop(TOKEN_ENV, None)  # the model's shell must not be able to read it
    uvicorn.run(create_app(server), host="0.0.0.0", port=int(os.environ.get(PORT_ENV, "8080")), log_level="warning")  # noqa: S104


if __name__ == "__main__":
    serve()
