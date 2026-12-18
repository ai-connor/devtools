"""The local portal server: config.json, the API adapter and the HTTP runtime invoker (hermetic)."""

from __future__ import annotations

import json
import sys
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "dashboard" / "api"))

import handler  # noqa: E402
import local_server  # noqa: E402
from starlette.testclient import TestClient  # noqa: E402


def _client(tmp_path: Path, *, with_dist: bool = True) -> TestClient:
    if with_dist:
        (tmp_path / "index.html").write_text("<html>portal</html>")
    return TestClient(local_server.build_app(str(tmp_path)))


def test_config_json_is_live_from_this_origin_without_cognito(tmp_path, monkeypatch):
    monkeypatch.setenv("STRANDLY_PORTAL_GITHUB_ORGS", "a, b")
    body = _client(tmp_path).get("/config.json").json()
    assert body["dataSource"] == "live"
    assert body["apiBase"] == "http://testserver"
    assert body["portalIdentity"]["githubOrgs"] == ["a", "b"]
    assert "cognitoDomain" not in body


def test_serves_the_bundle_and_reports_a_missing_one(tmp_path):
    assert "portal" in _client(tmp_path).get("/").text
    missing = _client(tmp_path / "none", with_dist=False).get("/")
    assert missing.status_code == 503 and "build.py web" in missing.json()["error"]


def test_api_builds_an_http_api_event_with_path_parameters(tmp_path):
    seen = {}

    def fake(event, context=None):
        seen.update(event)
        return {"statusCode": 200, "headers": {"content-type": "application/json"}, "body": "{}"}

    with mock.patch.object(handler, "lambda_handler", fake):
        response = _client(tmp_path).get("/api/sessions/abc?limit=5")
    assert response.status_code == 200
    assert seen["pathParameters"] == {"id": "abc"}
    assert seen["queryStringParameters"] == {"limit": "5"}
    assert seen["requestContext"]["http"] == {"method": "GET", "path": "/api/sessions/abc"}


def test_schedules_are_off_without_a_table_and_routed_to_their_handler_with_one(tmp_path, monkeypatch):
    monkeypatch.delenv("STRANDLY_SCHEDULES_TABLE", raising=False)
    assert _client(tmp_path).get("/api/schedules").status_code == 501

    from strandly.ops.lambdas.schedules_api import handler as schedules

    seen = {}

    def fake(event, context=None):
        seen["path"] = event["rawPath"]
        return {"statusCode": 200, "headers": {"content-type": "application/json"}, "body": "{}"}

    monkeypatch.setenv("STRANDLY_SCHEDULES_TABLE", "jobs")
    with mock.patch.object(schedules, "lambda_handler", fake):
        assert _client(tmp_path).get("/api/schedules/abc/runs").status_code == 200
    assert seen["path"] == "/api/schedules/abc/runs"


def test_a_failing_handler_is_a_502_with_the_reason(tmp_path):
    with mock.patch.object(handler, "lambda_handler", side_effect=RuntimeError("boom")):
        response = _client(tmp_path).get("/api/sessions")
    assert response.status_code == 502 and "boom" in response.json()["error"]


def test_invoker_talks_to_an_http_runtime_without_boto(monkeypatch):
    calls = []

    class Response:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def read(self):
            return json.dumps({"status": "accepted", "taskId": "t1"}).encode()

    def fake_request(url, session_id, payload, *, accept):
        calls.append((url, session_id, payload["prompt"], accept))
        return Response()

    monkeypatch.setattr("strandly.ops.runtime_client._http_request", fake_request)
    invoker = handler.RuntimeInvoker("http://agent:8080")
    assert invoker.launch("sess-1", "hi") == {"status": "accepted", "taskId": "t1"}
    assert calls == [("http://agent:8080", "sess-1", "hi", "application/json")]
