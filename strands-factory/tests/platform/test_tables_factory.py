"""``open_table`` backend selection, and the repo's own table users running on SQLite."""

from __future__ import annotations

import importlib
import sys
from decimal import Decimal
from pathlib import Path

import pytest

from strandly.core.config import Config
from strandly.core.session_ids import session_title_key
from strandly.ops.ledger import RunLedger
from strandly.ops.session_search import ledger_runs
from strandly.ops.session_titles import SessionTitleStore
from strandly.ops.work_product import STATUS_DRAFT, Finding, WorkProduct, WorkProductStore
from strandly.platform.tables import (
    ROLES,
    DocumentTable,
    TableResource,
    TableSpec,
    open_resource,
    open_table,
    resolve_spec,
)


@pytest.fixture
def env(tmp_path):
    return {"STRANDLY_PLATFORM": "local", "STRANDLY_TABLE_BACKEND": "sqlite",
            "STRANDLY_SQLITE_PATH": str(tmp_path / "sub" / "tables.db")}


@pytest.fixture
def local_env(env, monkeypatch):
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return env


# ---- selection ----


def test_aws_is_plain_boto3(monkeypatch):
    calls = []

    class Session:
        def __init__(self, region_name=None):
            calls.append(("session", region_name))

        def resource(self, name):
            calls.append(("resource", name))
            return self

        def Table(self, name):  # noqa: N802
            calls.append(("table", name))
            return "TABLE"

    import boto3

    monkeypatch.setattr(boto3, "Session", Session)
    assert open_table("runs", region="us-west-2", env={}) == "TABLE"
    assert calls == [("session", "us-west-2"), ("resource", "dynamodb"), ("table", "runs")]
    calls.clear()
    assert open_table("runs", env={"STRANDLY_PLATFORM": "aws"}) == "TABLE"
    assert calls[0] == ("session", None) or calls[0] == ("session",)  # Session() with no region


def test_local_without_backend_uses_dynamodb_local_when_endpoint_set(monkeypatch):
    import boto3

    monkeypatch.setattr(boto3, "Session", lambda **k: type("S", (), {
        "resource": lambda self, n: type("R", (), {"Table": lambda self, t: ("ddb", t)})()})())
    env = {"STRANDLY_PLATFORM": "local", "AWS_ENDPOINT_URL_DYNAMODB": "http://localhost:8000"}
    assert open_table("runs", env=env) == ("ddb", "runs")


def test_local_default_is_sqlite_and_path_is_created(env):
    t = open_table("runs", key="run_ledger", env=env)
    assert isinstance(t, DocumentTable)
    t.put_item(Item={"task_id": "a"})
    assert Path(env["STRANDLY_SQLITE_PATH"]).exists()
    # a second handle (another process, in real life) sees the same rows
    assert open_table("runs", key="run_ledger", env=env).get_item(Key={"task_id": "a"})["Item"]


def test_default_sqlite_path(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    t = open_table("runs", key="run_ledger", env={"STRANDLY_PLATFORM": "local"})
    t.put_item(Item={"task_id": "a"})
    assert (tmp_path / ".strandly" / "tables.db").exists()


def test_bad_backend_and_platform_raise(env):
    with pytest.raises(ValueError, match="STRANDLY_TABLE_BACKEND"):
        open_table("t", key="run_ledger", env={**env, "STRANDLY_TABLE_BACKEND": "oracle"})
    with pytest.raises(ValueError, match="STRANDLY_PLATFORM"):
        open_table("t", key="run_ledger", env={"STRANDLY_PLATFORM": "gcp"})


def test_key_schema_resolution():
    assert resolve_spec("people").hash == "person_id"
    custom = TableSpec("a", "b")
    assert resolve_spec(custom) is custom
    with pytest.raises(ValueError, match="unknown table role"):
        resolve_spec("nope")
    with pytest.raises(ValueError, match="pass key="):
        resolve_spec(None, "x")
    cfg = Config(values={"STRANDLY_RUN_LEDGER_TABLE": "runs-tbl"})
    assert resolve_spec(None, "runs-tbl", cfg) is ROLES["run_ledger"]


def test_registry_matches_the_cdk_data_stack():
    """Every role's hash key and GSI keys agree with infra/stacks/data_stack.py."""
    src = (Path(__file__).resolve().parents[2] / "infra/stacks/data_stack.py").read_text()
    for spec in ROLES.values():
        if spec.range is None:  # the schedules table lives in the scheduler stack
            assert f'name="{spec.hash}"' in src
        for ix in spec.indexes:
            assert f'name="{ix.hash}"' in src
            if ix.range:
                assert f'name="{ix.range}"' in src


# ---- the repo's table users on sqlite ----


def test_run_ledger_roundtrip_through_open_table(local_env):
    ledger = RunLedger("runs", region="us-west-2")
    ledger.start("t1", session_id="s1", prompt="hello", started_at="2026-01-01T00:00:01+00:00")
    ledger.start("t2", session_id="s2", started_at="2026-01-01T00:00:02+00:00")
    ledger.finish("t1", result="done", usage={"inputTokens": 3}, duration_ms=1500, session_id="s1")
    t = ledger.table()
    assert isinstance(t, DocumentTable)
    row = t.get_item(Key={"task_id": "t1"})["Item"]
    assert row["status"] != "running" and row["duration_ms"] == Decimal(1500)
    # a late fail() must not overwrite the finished row (conditional put on status = running)
    ledger.fail("t1", error="late", session_id="s1", only_if_running=True)
    assert t.get_item(Key={"task_id": "t1"})["Item"]["status"] == row["status"]
    # newest-first via the "recent" GSI, and the session filter used by session search
    recent = ledger_runs(t, limit=10)
    assert {r["task_id"] for r in recent} == {"t1", "t2"}
    assert [r["started_at"] for r in recent] == sorted((r["started_at"] for r in recent), reverse=True)
    assert [r["task_id"] for r in ledger_runs(t, session_id="s1", limit=10)] == ["t1"]


def test_work_product_roundtrip_through_open_table(local_env):
    store = WorkProductStore("wps")
    a = WorkProduct(session_id="gh-o-r-1-review-1", kind="review", title="A",
                    findings=[Finding(id="f1", file="a.py", line=3, tier="block", confidence=0.9, text="bug")],
                    created_at="2026-01-01T00:00:01+00:00", updated_at="2026-01-01T00:00:01+00:00")
    b = WorkProduct(session_id="gh-o-r-1-review-1", kind="triage", title="B",
                    created_at="2026-01-01T00:00:02+00:00", updated_at="2026-01-01T00:00:02+00:00")
    other = WorkProduct(session_id="gh-o-r-2-review-2", kind="review", title="C", status="posted")
    for wp in (a, b, other):
        store.put(wp)
    assert isinstance(store.table(), DocumentTable)
    got = store.get(a.id)
    assert got is not None and got.title == "A" and got.findings[0].text == "bug" and got.findings[0].confidence == 0.9
    assert [w.title for w in store.query_by_session("gh-o-r-1-review-1")] == ["B", "A"]
    assert {w.title for w in store.query_drafts()} == {"A", "B"}
    assert [w.title for w in store.query_drafts(kind="triage")] == ["B"]
    assert all(w.status == STATUS_DRAFT for w in store.query_drafts())
    curated = store.mark_curated(a.id, included_finding_ids=["f1"], curated_by="me")
    assert curated is not None and curated.status == "curated"
    assert {w.title for w in store.query_drafts()} == {"B"}


def test_session_titles_and_resource_on_sqlite(local_env):
    resource = open_resource({"runs": "run_ledger"})
    assert isinstance(resource, TableResource)
    store = SessionTitleStore(resource, "runs")
    store.put("s1", "First", updated_by="agent")
    store.put("s2", "Second", updated_by="person:1", person="person:1")
    assert store.titles(["s1", "s2", "s3"]) == {"s1": "First", "s2": "Second"}
    assert store.title("s1") == "First" and store.title("s3") is None
    store.put("s1", "", updated_by="agent")
    assert store.title("s1") is None
    # title rows carry no gsi_pk, so the "recent" listing never sees them
    runs = resource.Table("runs")
    assert runs.get_item(Key={"task_id": session_title_key("s2")})["Item"]["person"] == "person:1"
    with pytest.raises(ValueError):
        resource.Table("unregistered")


def test_session_title_tool_guard_on_sqlite(local_env):
    from strandly.tools.session_title import ledger_table_factory

    table = ledger_table_factory(Config(values={"STRANDLY_RUN_LEDGER_TABLE": "runs"}))()
    assert isinstance(table, DocumentTable)


def test_sessions_tool_resource_on_sqlite(local_env):
    from strandly.tools import sessions

    assert sessions.build_sessions_tool.__module__  # imported; wiring is exercised below
    cfg = Config(values={"STRANDLY_RUN_LEDGER_TABLE": "runs"})
    tool = sessions.build_sessions_tool(cfg)
    assert tool is not None


def test_dashboard_builders_use_the_factory(local_env, monkeypatch):
    api = Path(__file__).resolve().parents[2] / "dashboard" / "api"
    monkeypatch.syspath_prepend(str(api))
    sys.modules.pop("handler", None)
    handler = importlib.import_module("handler")
    monkeypatch.setenv("RUN_LEDGER_TABLE", "runs")
    monkeypatch.setenv("STRANDLY_WORK_PRODUCT_TABLE", "wps")
    RunLedger("runs").start("t1", session_id="s1", started_at="2026-01-01T00:00:01+00:00")
    reader = handler._build_reader()
    assert [r["task_id"] for r in reader.recent(5)] == ["t1"]
    handler._build_title_store().put("s1", "T", updated_by="agent")
    assert handler._build_title_store().title("s1") == "T"
    WorkProductStore("wps").put(WorkProduct(session_id="gh-x", kind="review", title="W"))
    assert [i["title"] for i in handler._build_work_product_reader().by_session("gh-x")] == ["W"]
    sys.modules.pop("handler", None)


def test_schedules_runs_reader_and_stuck_runs_scan_on_sqlite(local_env):
    from strandly.ops.lambdas import stuck_runs
    from strandly.ops.lambdas.schedules_api.handler import RunsReader

    ledger = RunLedger("runs")
    ledger.start("t1", session_id="sched-job1-20260101", started_at="2026-01-01T00:00:01+00:00")
    ledger.start("t2", session_id="sched-job12-20260101", started_at="2026-01-01T00:00:02+00:00")
    ledger.start("t3", session_id="sched-job1-20260102", started_at="2026-01-02T00:00:02+00:00")
    ledger.finish("t3", result="ok", session_id="sched-job1-20260102")
    table = ledger.table()
    runs = RunsReader(table).for_job("job1", since="2026-01-01", limit=10)
    assert [r["task_id"] for r in runs["runs"]] == ["t3", "t1"] and runs["complete"]
    errors: list[str] = []
    live = stuck_runs.scan_running(table, errors=errors)
    assert errors == [] and {r["task_id"] for r in live} == {"t1", "t2"}
