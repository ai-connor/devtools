"""The HTTP sandbox: ``sandbox/http_server.py`` served in-process, driven by ``HttpSandbox``.

The server really runs (uvicorn on an ephemeral port, in a thread) and commands really execute in a
temp workspace, so these tests cover the whole path: auth, wake, streamed exec, timeout and cancel
kills, file transfer through the Sandbox API, first-use hooks, session-id validation and the reaper.
"""

from __future__ import annotations

import asyncio
import importlib.util
import os
import stat
import threading
import time
from pathlib import Path

import httpx
import pytest

pytest.importorskip("uvicorn")
pytest.importorskip("starlette")
import uvicorn  # noqa: E402

from strandly.core import constants  # noqa: E402
from strandly.sandbox.http import HttpSandbox  # noqa: E402
from strandly.sandbox.runtime import SandboxCommandTimeoutError, sandbox_session_id  # noqa: E402
from strandly.sandbox.select import is_unwoken, supports_first_use_hooks  # noqa: E402

_ROOT = Path(__file__).resolve().parents[2]
TOKEN = "test-token-" + "x" * 20


def _load_server_module():
    spec = importlib.util.spec_from_file_location("strandly_http_server", _ROOT / "sandbox" / "http_server.py")
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


hs = _load_server_module()


class Running:
    def __init__(self, server, url: str, workspace: Path, home: Path) -> None:
        self.server, self.url, self.workspace, self.home = server, url, workspace, home


@pytest.fixture
def running(tmp_path, monkeypatch):
    home = tmp_path / "home"
    home.mkdir()
    workspace = tmp_path / "ws"
    workspace.mkdir()
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv(hs.TOKEN_ENV, TOKEN)  # as in production, until serve() drops it
    server = hs.SandboxServer(token=TOKEN, workspace=str(workspace), ttl_s=3600)
    config = uvicorn.Config(hs.create_app(server), host="127.0.0.1", port=0, log_level="error")
    uv = uvicorn.Server(config)
    thread = threading.Thread(target=uv.run, daemon=True)
    thread.start()
    deadline = time.monotonic() + 10
    while not uv.started:
        assert time.monotonic() < deadline, "server did not start"
        time.sleep(0.01)
    port = uv.servers[0].sockets[0].getsockname()[1]
    yield Running(server, f"http://127.0.0.1:{port}", workspace, home)
    uv.should_exit = True
    thread.join(timeout=10)


def make(running: Running, **kw) -> HttpSandbox:
    kw.setdefault("session_key", "gh-repo-issue-1")
    return HttpSandbox(url=running.url, token=TOKEN, **kw)


def auth() -> dict[str, str]:
    return {"Authorization": f"Bearer {TOKEN}"}


# ---- server ------------------------------------------------------------------------------------


def test_server_refuses_to_start_without_a_token(monkeypatch):
    with pytest.raises(ValueError):
        hs.SandboxServer(token="")
    monkeypatch.delenv(hs.TOKEN_ENV, raising=False)
    with pytest.raises(SystemExit) as excinfo:
        hs.serve()
    assert hs.TOKEN_ENV in str(excinfo.value)


def test_every_endpoint_requires_the_bearer_token(running):
    base = f"{running.url}/sessions/abc"
    for method, url in [("GET", f"{running.url}/ping"), ("POST", f"{base}/wake"),
                        ("POST", f"{base}/exec"), ("DELETE", base)]:
        assert httpx.request(method, url).status_code == 401
        assert httpx.request(method, url, headers={"Authorization": "Bearer nope"}).status_code == 401
        assert httpx.request(method, url, headers={"Authorization": TOKEN}).status_code == 401
    ping = httpx.get(f"{running.url}/ping", headers=auth())
    assert ping.status_code == 200
    assert "bash" in ping.json()["tools"] and ping.json()["workspace"] == str(running.workspace)


@pytest.mark.parametrize("sid", ["UPPER", "a_b", "uploads", "x" * 129, "a.b", "%2e%2e", "..", "a b"])
def test_bad_session_ids_are_rejected(running, sid):
    for action in ("wake", "exec"):
        r = httpx.post(f"{running.url}/sessions/{sid}/{action}", json={"command": "true"}, headers=auth())
        assert r.status_code in (400, 404), (sid, r.status_code)
    assert not (running.workspace / ".." / "a_b").exists()
    assert [p.name for p in running.workspace.iterdir()] == []


def test_wake_creates_the_session_dir_and_writes_the_credential(running):
    r = httpx.post(f"{running.url}/sessions/sess-1/wake", json={"gitCredential": "ghs_secret"}, headers=auth())
    body = r.json()
    assert r.status_code == 200 and body["status"] == "ready" and body["fresh"] is True
    assert body["sessionDir"] == str(running.workspace / "sess-1")
    assert (running.workspace / "sess-1").is_dir()
    assert body["gitCredentialStatus"] == "written"
    cred = running.home / ".git-credentials"
    assert stat.S_IMODE(cred.stat().st_mode) == 0o600
    assert "ghs_secret" in cred.read_text()
    assert "ghs_secret" not in r.text
    again = httpx.post(f"{running.url}/sessions/sess-1/wake", json={}, headers=auth()).json()
    assert again["fresh"] is False


def test_wake_reports_a_refused_download(running):
    item = {"token": "a" * 32, "url": "http://127.0.0.1:1/x", "path": f"{running.workspace}/uploads/u/f", "size": 3}
    r = httpx.post(f"{running.url}/sessions/s/wake", json={"downloads": [item]}, headers=auth())
    assert r.json()["downloadsStatus"]["a" * 32]["status"] == "failed: invalid URL"  # http needs opt-in


def test_exec_streams_ndjson_with_exit_code(running):
    httpx.post(f"{running.url}/sessions/s/wake", json={}, headers=auth())
    with httpx.stream(
        "POST", f"{running.url}/sessions/s/exec",
        json={"command": "echo out; echo err >&2; exit 3", "timeout": 10}, headers=auth(),
    ) as r:
        records = [__import__("json").loads(line) for line in r.iter_lines()]
    assert {"stream": "stdout", "data": "out\n"} in records
    assert {"stream": "stderr", "data": "err\n"} in records
    assert records[-1] == {"exit_code": 3, "timed_out": False}


def test_exec_needs_a_woken_session(running):
    r = httpx.post(f"{running.url}/sessions/never/exec", json={"command": "true"}, headers=auth())
    assert r.status_code == 404


def test_command_environment_does_not_hold_the_token(running):
    httpx.post(f"{running.url}/sessions/s/wake", json={}, headers=auth())
    r = httpx.post(f"{running.url}/sessions/s/exec", json={"command": "env"}, headers=auth())
    assert TOKEN not in r.text and hs.TOKEN_ENV not in r.text
    r = httpx.post(
        f"{running.url}/sessions/s/exec", json={"command": "true", "env": {hs.TOKEN_ENV: "x"}}, headers=auth()
    )
    assert r.status_code == 400


def test_delete_removes_the_session(running):
    httpx.post(f"{running.url}/sessions/s/wake", json={}, headers=auth())
    assert httpx.delete(f"{running.url}/sessions/s", headers=auth()).json() == {"deleted": True}
    assert not (running.workspace / "s").exists()
    assert httpx.delete(f"{running.url}/sessions/s", headers=auth()).json() == {"deleted": False}


def test_reaper_deletes_only_idle_marked_sessions_without_running_commands(running):
    server = running.server
    for sid in ("idle", "fresh", "busy"):
        httpx.post(f"{running.url}/sessions/{sid}/wake", json={}, headers=auth())
    (running.workspace / "uploads").mkdir()
    (running.workspace / "stray").mkdir()  # no marker: not ours
    later = time.time() + 7200  # past the 3600 s TTL
    for sid in ("fresh",):
        os.utime(running.workspace / sid / hs.MARKER, (later, later))
    server.running["busy"] = {1}
    assert sorted(server.reap_once(now=later + 1)) == ["idle"]
    assert not (running.workspace / "idle").exists()
    for kept in ("fresh", "busy", "uploads", "stray"):
        assert (running.workspace / kept).exists()


def test_activity_slides_the_ttl(running):
    httpx.post(f"{running.url}/sessions/s/wake", json={}, headers=auth())
    marker = running.workspace / "s" / hs.MARKER
    os.utime(marker, (1, 1))
    httpx.post(f"{running.url}/sessions/s/exec", json={"command": "true"}, headers=auth())
    assert time.time() - marker.stat().st_mtime < 60


def test_constants_mirror_the_harness():
    assert hs.GIT_CREDENTIAL_KEY == constants.SANDBOX_GIT_CREDENTIAL_KEY
    assert hs.GIT_CREDENTIAL_STATUS_KEY == constants.SANDBOX_GIT_CREDENTIAL_STATUS_KEY
    assert hs.GIT_CREDENTIAL_WRITTEN == constants.SANDBOX_GIT_CREDENTIAL_WRITTEN
    assert hs.DOWNLOADS_KEY == constants.SANDBOX_DOWNLOADS_KEY
    assert hs.DOWNLOADS_STATUS_KEY == constants.SANDBOX_DOWNLOADS_STATUS_KEY
    assert hs.DOWNLOAD_OK == constants.SANDBOX_DOWNLOAD_OK
    assert hs.DEFAULT_WORKSPACE == constants.SANDBOX_MOUNT_PATH
    assert hs.DEFAULT_SESSION_TTL_S == constants.SANDBOX_SESSION_TTL_SECONDS
    assert (hs.TIMEOUT_MIN, hs.TIMEOUT_MAX, hs.TIMEOUT_DEFAULT) == (
        constants.SANDBOX_COMMAND_TIMEOUT_MIN, constants.SANDBOX_COMMAND_TIMEOUT_MAX,
        constants.SANDBOX_COMMAND_TIMEOUT_DEFAULT,
    )


# ---- HttpSandbox -------------------------------------------------------------------------------


async def test_execute_stdout_stderr_exit_code_and_default_cwd(running):
    sandbox = make(running)
    result = await sandbox.execute("echo out; echo err >&2; pwd; exit 4")
    sid = sandbox_session_id("gh-repo-issue-1")
    assert sandbox.session_id == sid
    assert result.exit_code == 4
    assert result.stdout == f"out\n{running.workspace}/{sid}\n"
    assert result.stderr == "err\n"


async def test_streaming_yields_chunks_before_the_result(running):
    sandbox = make(running)
    seen = [c async for c in sandbox.execute_streaming("echo a; sleep 0.2; echo b >&2")]
    assert [type(c).__name__ for c in seen] == ["StreamChunk", "StreamChunk", "ExecutionResult"]
    assert seen[-1].exit_code == 0


async def test_env_and_cwd_are_honoured(running):
    sandbox = make(running)
    (running.workspace / "elsewhere").mkdir()
    result = await sandbox.execute("echo $FOO; pwd", env={"FOO": "a b"}, cwd=str(running.workspace / "elsewhere"))
    assert result.stdout == f"a b\n{running.workspace}/elsewhere\n"
    assert (await sandbox.execute("echo $GIT_PAGER")).stdout == "cat\n"


async def test_timeout_is_a_result_and_kills_the_process_group(running):
    sandbox = make(running)
    result = await sandbox.execute("sleep 60 & echo $! > pid; wait", timeout=1)
    assert result.exit_code == 124
    assert "timed out after 1s" in result.stderr
    pid = int((await _session_file(running, sandbox, "pid")).strip())
    await _wait_dead(pid)


async def test_cancel_signal_stops_the_wait_and_kills_the_command(running):
    sandbox = make(running)
    await sandbox.execute("true")  # wake first: the signal must land while the command runs
    signal = threading.Event()
    threading.Timer(0.6, signal.set).start()
    started = time.monotonic()
    result = await sandbox.execute("sleep 60 & echo $! > pid; wait", cancel_signal=signal)
    assert time.monotonic() - started < 10
    assert result.exit_code == 130 and "cancelled" in result.stderr
    await _wait_dead(int((await _session_file(running, sandbox, "pid")).strip()))


async def test_a_bound_cancel_signal_is_honoured(running):
    sandbox = make(running)
    await sandbox.execute("true")
    signal = threading.Event()
    sandbox.bind_cancel_signal(signal)
    threading.Timer(0.5, signal.set).start()
    assert (await sandbox.execute("sleep 60")).exit_code == 130


async def test_a_backgrounded_child_does_not_hold_the_command_open(running):
    sandbox = make(running)
    started = time.monotonic()
    result = await sandbox.execute("sleep 30 & echo $! > pid; echo hi")
    assert result.stdout == "hi\n" and time.monotonic() - started < 10
    pid = int((await _session_file(running, sandbox, "pid")).strip())
    os.kill(pid, 0)  # still alive: the command's own backgrounded work is left alone
    os.kill(pid, 9)


async def test_write_and_read_files_through_the_sandbox_api(running):
    sandbox = make(running)
    data = os.urandom(120_000)  # several write chunks and read slices
    await sandbox.write_file("sub/dir/blob.bin", data)
    assert await sandbox.read_file("sub/dir/blob.bin") == data
    await sandbox.write_file("t.txt", "héllo\n".encode())
    assert await sandbox.read_file("t.txt") == "héllo\n".encode()
    with pytest.raises(FileNotFoundError):
        await sandbox.read_file("missing.txt")
    assert not [p for p in (running.workspace / sandbox.session_id).rglob("*.part")]


async def test_wake_is_lazy_and_first_use_hooks_run_once_before_the_first_command(running):
    sandbox = make(running)
    assert supports_first_use_hooks(sandbox) and is_unwoken(sandbox) and sandbox.ready is False
    assert not (running.workspace / sandbox.session_id).exists()  # nothing contacted yet
    calls: list[str] = []

    async def hook() -> None:
        calls.append((await sandbox.execute("echo hook-ran > marker; echo $PWD")).stdout.strip())

    sandbox.add_first_use_hook(hook)
    result = await sandbox.execute("cat marker")
    assert result.stdout == "hook-ran\n"  # the hook finished before the triggering command
    await sandbox.execute("true")
    assert len(calls) == 1 and sandbox.ready and not is_unwoken(sandbox)


async def test_wake_sends_the_git_credential_and_bootstraps_git(running):
    sandbox = make(running, github_token="ghs_abc", git_author_name="Bot", git_author_email="bot@example.com")
    assert (await sandbox.execute("git config --global user.name")).stdout == "Bot\n"
    assert "ghs_abc" in (running.home / ".git-credentials").read_text()
    assert (await sandbox.execute("git config --global credential.helper")).stdout == "store\n"


async def test_a_reaped_session_is_woken_again_transparently(running):
    sandbox = make(running)
    await sandbox.execute("echo x > f")
    running.server.reap_once(now=time.time() + 10**7)
    assert not (running.workspace / sandbox.session_id).exists()
    result = await sandbox.execute("echo back")
    assert result.stdout == "back\n"


async def test_a_wrong_token_is_a_clear_unavailable_error(running):
    from strandly.sandbox.runtime import SandboxUnavailableError

    sandbox = HttpSandbox(url=running.url, token="wrong", session_key="k")
    with pytest.raises(SandboxUnavailableError, match="token"):
        await sandbox.execute("true")


async def test_an_unreachable_server_is_unavailable_not_a_hang(running, monkeypatch):
    from strandly.sandbox import http as http_module
    from strandly.sandbox.runtime import SandboxUnavailableError

    monkeypatch.setattr(http_module, "_sleep", lambda _s: None)
    sandbox = HttpSandbox(url="http://127.0.0.1:1", token=TOKEN, session_key="k")
    with pytest.raises(SandboxUnavailableError):
        await sandbox.execute("true")


async def test_a_stuck_stream_raises_the_runtime_timeout_error(running, monkeypatch):
    from strandly.sandbox import http as http_module

    monkeypatch.setattr(http_module, "_TRANSPORT_GRACE_SECONDS", -0.5)
    sandbox = make(running)
    with pytest.raises(SandboxCommandTimeoutError):
        await sandbox.execute("echo partial; sleep 20", timeout=1)


async def test_start_downloads_reports_failures_as_notices(running):
    sandbox = make(running)
    future = sandbox.start_downloads(
        [{"name": "f.txt", "url": "http://127.0.0.1:1/x", "path": f"{running.workspace}/uploads/u/f.txt", "size": 3}]
    )
    results = await asyncio.wrap_future(future)
    assert list(results.values()) == ["invalid URL"]
    notices, count = sandbox.notices_since(0)
    assert count == 1 and "f.txt" in notices[0]
    assert (await sandbox.execute("echo ok")).stdout == "ok\n"  # the session was woken by it


# ---- helpers -----------------------------------------------------------------------------------


async def _session_file(running: Running, sandbox: HttpSandbox, name: str) -> str:
    return (running.workspace / sandbox.session_id / name).read_text()


async def _wait_dead(pid: int) -> None:
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"process {pid} is still running")
