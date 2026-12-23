"""A sandbox backed by the platform-neutral HTTP sandbox server (``sandbox/http_server.py``).

The ``local`` (Docker Compose) and ``azure`` (Container Apps) platforms have no AgentCore, so the
shell and filesystem live behind plain HTTP: ``POST /sessions/{id}/wake`` to create a session
directory (carrying the git credential and attachment URLs in the body, never in a command),
``POST /sessions/{id}/exec`` for a streamed NDJSON command, bearer-token auth throughout. The
session id derives from the harness session exactly as on AgentCore (:func:`sandbox_session_id`),
so a conversation keeps its workspace across invocations.

The public behaviour mirrors :class:`~strandly.sandbox.runtime.RuntimeSandbox`: the session wakes
lazily at first use, first-use hooks (the skills push) run once after the wake, a command stops
waiting when its cancel signal is set, and file reads and writes are the same checksummed,
chunked shell scripts. Differences: no TTL (the server reaps idle sessions), no platform
health/recovery machinery, and cancelling a command kills it (the server kills the command's
process group when the connection drops). Isolation is weaker than a per-session VM: see the
server's docstring.
"""

from __future__ import annotations

import asyncio
import concurrent.futures
import contextlib
import json
import logging
import threading
import time
import uuid
from typing import TYPE_CHECKING, Any

import httpx
from strands.sandbox.posix_shell import PosixShellSandbox, build_shell_env_prefix
from strands.sandbox.types import ExecutionResult, StreamChunk

from strandly.core.constants import (
    SANDBOX_DOWNLOAD_OK,
    SANDBOX_DOWNLOADS_KEY,
    SANDBOX_DOWNLOADS_STATUS_KEY,
    SANDBOX_GIT_COMMIT_EMAIL,
    SANDBOX_GIT_COMMIT_NAME,
    SANDBOX_GIT_CREDENTIAL_KEY,
    SANDBOX_GIT_CREDENTIAL_STATUS_KEY,
    SANDBOX_GIT_CREDENTIAL_WRITTEN,
    SANDBOX_GIT_PAGER_ENV,
)
from strandly.sandbox.runtime import (
    _CANCEL_POLL_SECONDS,
    _COMMAND_CANCEL_SIGNAL,
    _IN_FIRST_USE_HOOK,
    RuntimeSandbox,
    SandboxCommandTimeoutError,
    SandboxExecutionUncertainError,
    SandboxUnavailableError,
    _clamp_timeout,
    _CommandCancelled,
    _download_status,
    sandbox_session_id,
)
from strandly.sandbox.scripts import cache_env_prefix, git_bootstrap_script

if TYPE_CHECKING:
    from collections.abc import AsyncGenerator, Awaitable, Callable


logger = logging.getLogger(__name__)

#: Seconds past a command's own budget before the client gives up on a stream the server should
#: have ended (the server enforces the budget and kills the process group).
_TRANSPORT_GRACE_SECONDS = 30.0
#: The server sends a keepalive record at least this often; silence for much longer is a dead link.
_READ_TIMEOUT_SECONDS = 90.0
_CONNECT_TIMEOUT_SECONDS = 10.0
_WAKE_READ_TIMEOUT_SECONDS = 300.0
_WAKE_ATTEMPTS = 3
_WAKE_RETRY_DELAY_SECONDS = 2.0

HTTP_CANCELLED_NOTE = (
    "[strandly-sandbox] cancelled: the turn or background task that issued this command was "
    "cancelled, so the command was stopped."
)


def _sleep(seconds: float) -> None:
    """``time.sleep`` behind a seam so tests can skip retry delays."""
    time.sleep(seconds)


class _SessionGone(Exception):
    """The server has no such session (reaped, or a fresh volume): wake it and send again."""


class HttpSandbox(PosixShellSandbox):
    """Execute commands and file operations in a session of the HTTP sandbox server.

    Only :meth:`execute_streaming` talks to the server; ``read_file`` / ``write_file`` are
    :class:`~strandly.sandbox.runtime.RuntimeSandbox`'s own (checksummed slices, chunked writes),
    which need nothing but :meth:`execute`.
    """

    def __init__(
        self,
        *,
        url: str,
        token: str,
        session_key: str | None = None,
        session_id: str | None = None,
        workdir: str | None = None,
        github_token: str | None = None,
        git_author_name: str = SANDBOX_GIT_COMMIT_NAME,
        git_author_email: str = SANDBOX_GIT_COMMIT_EMAIL,
    ) -> None:
        """Initialize the sandbox. Nothing is contacted until the first command.

        Args:
            url: Base URL of the sandbox server (``http://sandbox:8080``).
            token: The server's bearer token (``STRANDLY_SANDBOX_TOKEN``).
            session_key: The harness session key the sandbox session derives from. Ignored when
                ``session_id`` is given.
            session_id: An explicit session id (must match ``[a-z0-9-]{1,128}``).
            workdir: Default working directory; ``None`` is the session directory the server
                reports at wake.
            github_token: The sandbox's own ``Contents``-scoped git credential (never the
                ``use_github`` token). ``None`` leaves the sandbox credential-free.
        """
        self.url = url.rstrip("/")
        self._token = token
        self.session_id = session_id or sandbox_session_id(session_key)
        self.workdir: str | None = workdir
        self._github_token = github_token
        self.git_author_name = git_author_name
        self.git_author_email = git_author_email
        self._cancel_signal: threading.Event | None = None
        # Threading locks, not asyncio ones: subagents share this object across event loops (see
        # RuntimeSandbox.__init__ for the deadlock this avoids).
        self._ready = False
        self._ready_lock = threading.Lock()
        self._first_use_hooks: list[Callable[[], Awaitable[None]]] = []
        self._first_use_ran = 0
        self._first_use_lock = threading.Lock()
        self._notices: list[str] = []
        self._notices_lock = threading.Lock()
        self._downloads: list[concurrent.futures.Future[dict[str, str]]] = []
        self._downloads_lock = threading.Lock()

    # Shared with RuntimeSandbox: they use only the attributes initialised above, ``execute`` and
    # ``_error_context``. Borrowing the functions keeps one copy of the lazy-wake, hook, notice and
    # file-transfer logic.
    ready = RuntimeSandbox.ready
    add_first_use_hook = RuntimeSandbox.add_first_use_hook
    _run_first_use_hooks_sync = RuntimeSandbox._run_first_use_hooks_sync
    _in_background = RuntimeSandbox._in_background
    _log_background_failure = RuntimeSandbox._log_background_failure
    bind_cancel_signal = RuntimeSandbox.bind_cancel_signal
    _add_notice = RuntimeSandbox._add_notice
    notices_since = RuntimeSandbox.notices_since
    _await_downloads = RuntimeSandbox._await_downloads
    read_file = RuntimeSandbox.read_file
    _read_slice = RuntimeSandbox._read_slice
    write_file = RuntimeSandbox.write_file
    _write_step = RuntimeSandbox._write_step
    get_tools = RuntimeSandbox.get_tools

    def _error_context(self) -> str:
        return f"[sandbox_url={self.url}, session={self.session_id}]"

    def _headers(self) -> dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"}

    def _session_url(self, action: str) -> str:
        return f"{self.url}/sessions/{self.session_id}/{action}"

    # ---- wake ----------------------------------------------------------------------------------

    def _wake_sync(self, downloads: list[dict[str, Any]] | None = None) -> dict[str, Any]:
        """``POST .../wake`` (with the git credential and any attachment URLs). **Blocking.**

        The credential is re-sent on every wake: a restarted server container has lost its
        ``$HOME``. Retries a refused connection or a 5xx a couple of times (a container still
        starting); a 401 or 400 is final.
        """
        payload: dict[str, Any] = {}
        if self._github_token:
            payload[SANDBOX_GIT_CREDENTIAL_KEY] = self._github_token
        if downloads is not None:
            payload[SANDBOX_DOWNLOADS_KEY] = downloads
        timeout = httpx.Timeout(_WAKE_READ_TIMEOUT_SECONDS, connect=_CONNECT_TIMEOUT_SECONDS)
        last = ""
        for attempt in range(_WAKE_ATTEMPTS):
            if attempt:
                _sleep(_WAKE_RETRY_DELAY_SECONDS)
            try:
                response = httpx.post(self._session_url("wake"), json=payload, headers=self._headers(), timeout=timeout)
            except httpx.HTTPError as e:
                last = type(e).__name__
                continue
            if response.status_code in (401, 403):
                raise SandboxUnavailableError(
                    f"The sandbox rejected the agent's token (HTTP {response.status_code}) "
                    f"{self._error_context()}. STRANDLY_SANDBOX_TOKEN must match on both sides."
                )
            if response.status_code >= 500:
                last = f"HTTP {response.status_code}"
                continue
            if response.status_code != 200:
                raise SandboxUnavailableError(
                    f"The sandbox refused to wake (HTTP {response.status_code}: {response.text[:200]}) "
                    f"{self._error_context()}."
                )
            try:
                answer = response.json()
            except ValueError:
                answer = None
            if not isinstance(answer, dict):
                raise SandboxUnavailableError(f"The sandbox gave a malformed wake answer {self._error_context()}.")
            return answer
        raise SandboxUnavailableError(
            f"The sandbox could not be reached {self._error_context()} ({last}). Do not retry in a loop: "
            "finish with what you have, or report that the sandbox is down."
        )

    def _note_wake(self, answer: dict[str, Any]) -> None:
        session_dir = answer.get("sessionDir")
        if self.workdir is None and isinstance(session_dir, str):
            self.workdir = session_dir
        if self._github_token and answer.get(SANDBOX_GIT_CREDENTIAL_STATUS_KEY) != SANDBOX_GIT_CREDENTIAL_WRITTEN:
            logger.warning("sandbox did not confirm writing the git credential %s", self._error_context())
        if answer.get("missingTools"):
            logger.warning("sandbox image is missing tools %s %s", answer["missingTools"], self._error_context())

    def _bootstrap_sync(self) -> None:
        """Configure git in the session (commit identity, credential helper). Best-effort."""
        script = git_bootstrap_script(
            workdir=self.workdir or ".",
            expect_credential=bool(self._github_token),
            author_name=self.git_author_name,
            author_email=self.git_author_email,
        )
        try:
            exit_code, _out, err = self._collect_sync(script, 180)
        except SandboxUnavailableError:
            raise
        except Exception as e:  # noqa: BLE001 - optional git setup must not cost the turn
            logger.warning("sandbox git setup failed (%s) %s", type(e).__name__, self._error_context())
            return
        if exit_code != 0:
            logger.warning("sandbox git setup exited %s: %s %s", exit_code, err.strip()[-300:], self._error_context())

    def _prepare_once_sync(self) -> None:
        """Wake + git-configure at most once. **Blocking; worker thread.**"""
        if self._ready:
            return
        with self._ready_lock:
            if self._ready:
                return
            self._note_wake(self._wake_sync())
            self._bootstrap_sync()
            self._ready = True

    def _ready_sync(self, *, run_hooks: bool) -> None:
        self._prepare_once_sync()
        if run_hooks and self._first_use_ran < len(self._first_use_hooks):
            self._run_first_use_hooks_sync()

    async def _ensure_ready(self, cancel_signal: threading.Event | None = None) -> None:
        """Wake, then run the first-use hooks, before the first command. See ``RuntimeSandbox._ensure_ready``."""
        in_hook = _IN_FIRST_USE_HOOK.get()
        if self._ready and (in_hook or self._first_use_ran >= len(self._first_use_hooks)):
            return
        if cancel_signal is not None and cancel_signal.is_set():
            raise _CommandCancelled()
        if cancel_signal is None:
            await asyncio.to_thread(self._ready_sync, run_hooks=not in_hook)
            return
        await self._in_background(lambda: self._ready_sync(run_hooks=not in_hook), cancel_signal)

    # ---- command execution ---------------------------------------------------------------------

    def _wrap(self, command: str, env: dict[str, str] | None) -> str:
        """The shell text sent: pager pins, the cache env and the caller's ``env`` ahead of ``command``."""
        return f"export {SANDBOX_GIT_PAGER_ENV} && " + cache_env_prefix() + build_shell_env_prefix(env) + command

    def _body(self, command: str, budget: int, cwd: str | None, env: dict[str, str] | None) -> dict[str, Any]:
        body: dict[str, Any] = {"command": self._wrap(command, env), "timeout": budget}
        cwd = cwd or self.workdir
        if cwd:
            body["cwd"] = cwd
        return body

    def _collect_sync(self, command: str, budget: int) -> tuple[int, str, str]:
        """Run a command to completion without streaming (the bootstrap). **Blocking.**"""
        out: list[str] = []
        err: list[str] = []
        exit_code = -1
        timeout = httpx.Timeout(_READ_TIMEOUT_SECONDS, connect=_CONNECT_TIMEOUT_SECONDS)
        try:
            with httpx.stream(
                "POST", self._session_url("exec"), json=self._body(command, budget, None, None),
                headers=self._headers(), timeout=timeout,
            ) as response:
                if response.status_code != 200:
                    response.read()
                    raise SandboxUnavailableError(
                        f"The sandbox refused a command (HTTP {response.status_code}) {self._error_context()}."
                    )
                for line in response.iter_lines():
                    record = _parse(line)
                    if record.get("stream") == "stdout":
                        out.append(record["data"])
                    elif record.get("stream") == "stderr":
                        err.append(record["data"])
                    elif "exit_code" in record:
                        exit_code = int(record["exit_code"])
        except httpx.HTTPError as e:
            raise SandboxUnavailableError(
                f"The sandbox could not be reached {self._error_context()} ({type(e).__name__})."
            ) from e
        return exit_code, "".join(out), "".join(err)

    async def execute_streaming(
        self,
        command: str,
        *,
        timeout: float | None = None,
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        **kwargs: Any,
    ) -> AsyncGenerator[StreamChunk | ExecutionResult, None]:
        """Execute ``command`` in the session, streaming stdout/stderr as it arrives.

        Args:
            command: The shell command.
            timeout: Server-enforced limit in seconds (clamped to 1-3600; default 1800). A command
                that runs out of time is a *result* (exit 124, output kept, a note on stderr).
            cwd: Working directory; ``None`` is the session directory.
            env: Environment variables, applied with ``export`` (keys validated, values quoted).
            **kwargs: ``cancel_signal`` (a :class:`threading.Event`) takes precedence over the
                context's and the bound signal; once set the command is killed and the result has
                exit code 130. Anything else is ignored.

        Raises:
            SandboxCommandTimeoutError: The server did not end a stream it should have.
            SandboxExecutionUncertainError: The connection failed mid-command; it may have run.
            SandboxUnavailableError: The sandbox could not be reached or woken.
        """
        budget = _clamp_timeout(timeout)
        own = kwargs.get("cancel_signal")
        cancel_signal = (
            None
            if _IN_FIRST_USE_HOOK.get()
            else (own if isinstance(own, threading.Event) else (_COMMAND_CANCEL_SIGNAL.get() or self._cancel_signal))
        )
        stdout_parts: list[str] = []
        stderr_parts: list[str] = []
        try:
            await self._await_downloads(cancel_signal)
            await self._ensure_ready(cancel_signal)
            if cancel_signal is not None and cancel_signal.is_set():
                raise _CommandCancelled()
            body = self._body(command, budget, cwd, env)
            result: dict[str, Any] | None = None
            for attempt in range(2):
                try:
                    async for record in self._stream(body, budget, cancel_signal):
                        if "stream" in record:
                            (stdout_parts if record["stream"] == "stdout" else stderr_parts).append(record["data"])
                            yield StreamChunk(data=record["data"], stream_type=record["stream"])
                        elif "exit_code" in record:
                            result = record
                    break
                except _SessionGone:
                    # The session is gone (reaped, or the server's volume is new): the command did not run.
                    if attempt:
                        raise SandboxUnavailableError(
                            f"The sandbox keeps losing its session {self._error_context()}. The command "
                            "did NOT run. Report that the sandbox is unstable instead of retrying in a loop."
                        ) from None
                    with self._ready_lock:
                        self._ready = False
                    await self._ensure_ready(cancel_signal)
        except _CommandCancelled:
            stderr = "".join(stderr_parts)
            yield ExecutionResult(
                exit_code=130, stdout="".join(stdout_parts),
                stderr=stderr + ("\n" if stderr and not stderr.endswith("\n") else "") + HTTP_CANCELLED_NOTE,
            )
            return
        except SandboxCommandTimeoutError as e:
            raise e.with_output(stdout="".join(stdout_parts), stderr="".join(stderr_parts)) from e.__cause__
        except SandboxExecutionUncertainError as e:
            raise e.with_output(stdout="".join(stdout_parts), stderr="".join(stderr_parts)) from None

        stderr = "".join(stderr_parts)
        if result is None:
            raise SandboxExecutionUncertainError(
                f"The sandbox closed the output stream without an exit status {self._error_context()}: "
                "the command may or may not have finished. Check before running it again.",
                stdout="".join(stdout_parts), stderr=stderr,
            )
        exit_code = int(result["exit_code"])
        if result.get("timed_out"):
            stderr += (
                f"\n[strandly-sandbox] command timed out after {budget}s and was terminated. "
                "Re-run with a larger timeout, or split it into smaller steps."
            )
            if exit_code in (0, -1):
                exit_code = 124
        yield ExecutionResult(exit_code=exit_code, stdout="".join(stdout_parts), stderr=stderr)

    async def _stream(
        self, body: dict[str, Any], budget: int, cancel_signal: threading.Event | None
    ) -> AsyncGenerator[dict[str, Any], None]:
        """POST the command and yield its NDJSON records, honouring the cancel signal and a deadline.

        A client per call: ``httpx.AsyncClient`` binds to the event loop that first used it, and
        subagents share this object across loops. Leaving the ``async with`` closes the connection,
        which is what makes the server kill an abandoned command.
        """
        timeout = httpx.Timeout(_READ_TIMEOUT_SECONDS, connect=_CONNECT_TIMEOUT_SECONDS)
        loop = asyncio.get_running_loop()
        allowance = budget + _TRANSPORT_GRACE_SECONDS
        deadline = loop.time() + allowance
        started = False
        pending: asyncio.Future[str] | None = None
        try:
            async with (
                httpx.AsyncClient(timeout=timeout) as client,
                client.stream("POST", self._session_url("exec"), json=body, headers=self._headers()) as response,
            ):
                if response.status_code == 404:
                    raise _SessionGone()
                if response.status_code != 200:
                    await response.aread()
                    raise SandboxUnavailableError(
                        f"The sandbox refused the command (HTTP {response.status_code}: "
                        f"{response.text[:200]}) {self._error_context()}. It was NOT run."
                    )
                started = True
                lines = response.aiter_lines()
                try:
                    while True:
                        if cancel_signal is not None and cancel_signal.is_set():
                            raise _CommandCancelled()
                        remaining = deadline - loop.time()
                        if remaining <= 0:
                            raise SandboxCommandTimeoutError(timeout=allowance, context=self._error_context())
                        if pending is None:
                            pending = asyncio.ensure_future(lines.__anext__())
                        wait = remaining if cancel_signal is None else min(remaining, _CANCEL_POLL_SECONDS)
                        done, _ = await asyncio.wait({pending}, timeout=wait)
                        if not done:
                            continue
                        task, pending = pending, None
                        try:
                            line = task.result()
                        except StopAsyncIteration:
                            return
                        record = _parse(line)
                        if "hb" not in record:
                            yield record
                finally:
                    if pending is not None:
                        pending.cancel()
                        with contextlib.suppress(BaseException):
                            await pending
        except httpx.HTTPError as e:
            if not started:
                raise SandboxUnavailableError(
                    f"The sandbox could not be reached {self._error_context()} ({type(e).__name__}). "
                    "The command was NOT run."
                ) from e
            raise SandboxExecutionUncertainError(
                f"The connection to the sandbox failed mid-command {self._error_context()} "
                f"({type(e).__name__}): the command may or may not have finished. Check before running it again."
            ) from e

    # ---- attachments ---------------------------------------------------------------------------

    def start_downloads(self, files: list[dict[str, Any]]) -> concurrent.futures.Future[dict[str, str]]:
        """Download ``files`` (``{name, url, path, size}``) into the sandbox in a background thread.

        The URLs travel in the wake body, never a (logged) command. The next command waits for this.
        Resolves to ``{path: "ok" | reason}``; failures also become a notice for the model.
        """
        future: concurrent.futures.Future[dict[str, str]] = concurrent.futures.Future()

        def run() -> None:
            try:
                future.set_result(self._download_sync(files))
            except BaseException as e:  # noqa: BLE001 - reported, never silent
                logger.exception("attachment downloads crashed %s", self._error_context())
                self._add_notice(
                    "The attached files could not be copied into the sandbox. Tell the user; they can attach them again."
                )
                future.set_exception(e)

        threading.Thread(target=run, name="strandly-sandbox-downloads", daemon=True).start()
        with self._downloads_lock:
            self._downloads.append(future)
        return future

    def _download_sync(self, files: list[dict[str, Any]]) -> dict[str, str]:
        items = [{"token": uuid.uuid4().hex, **{k: f[k] for k in ("url", "path", "size")}} for f in files]
        try:
            # A wake is idempotent, so a warm session takes the same call; a cold one is woken by it.
            with self._ready_lock:
                answer = self._wake_sync(items)
                self._note_wake(answer)
                if not self._ready:
                    self._bootstrap_sync()
                    self._ready = True
            statuses = answer.get(SANDBOX_DOWNLOADS_STATUS_KEY)
            if isinstance(statuses, dict):
                results = {i["path"]: _download_status(statuses.get(i["token"])) for i in items}
            else:
                results = {i["path"]: "the sandbox gave no status" for i in items}
        except Exception as e:  # noqa: BLE001 - every file is reported instead
            logger.warning("attachment downloads failed %s", self._error_context(), exc_info=True)
            results = {f["path"]: f"the sandbox was unavailable ({type(e).__name__})" for f in files}
        failed = [f for f in files if results[f["path"]] != SANDBOX_DOWNLOAD_OK]
        if failed:
            self._add_notice(
                "These attached files did not arrive in the sandbox: "
                + "; ".join(
                    f"{json.dumps(f['name'], ensure_ascii=False)} at {json.dumps(f['path'], ensure_ascii=False)}: "
                    f"{results[f['path']]}"
                    for f in failed
                )
                + ". Tell the user; they can attach them again."
            )
        return results

    async def close(self) -> None:
        """Release the sandbox. Does not delete the session: persistence across invocations is the point."""

    async def delete_session(self) -> None:
        """Delete this session's directory on the server (best-effort; for a poisoned workspace or cleanup)."""
        try:
            async with httpx.AsyncClient(timeout=30) as client:
                await client.delete(f"{self.url}/sessions/{self.session_id}", headers=self._headers())
        except httpx.HTTPError as e:
            logger.warning("deleting sandbox session failed (%s) %s", type(e).__name__, self._error_context())
        else:
            with self._ready_lock:
                self._ready = False


def _parse(line: str) -> dict[str, Any]:
    """One NDJSON record; an unparsable line is a protocol error, not output."""
    try:
        record = json.loads(line)
    except ValueError:
        return {}
    return record if isinstance(record, dict) else {}


__all__ = ["HttpSandbox"]
