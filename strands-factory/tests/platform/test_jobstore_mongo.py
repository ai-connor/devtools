"""The schedules store contract, run against the DynamoDB ``JobStore`` (over the in-memory DynamoDB
client of ``tests/fake_schedules.py``) and ``MongoJobStore`` (over the in-memory Mongo collection), so
the two stay interchangeable."""

from __future__ import annotations

import pytest
from fake_mongo import FakeCollection

from fake_schedules import FakeDynamoDB
from strandly.ops.schedules.model import (
    STATUS_ACTIVE,
    STATUS_COMPLETED,
    STATUS_EXPIRED,
    STATUS_PAUSED,
    Actor,
    CheckSpec,
    Job,
    LastRun,
    NotifyTarget,
    Revision,
)
from strandly.ops.schedules.store import ConflictError, JobStore
from strandly.platform import jobstore_mongo
from strandly.platform.jobstore_mongo import MongoJobStore, open_job_store

ALICE = Actor("portal:alice", "dashboard")
AT = "2030-01-01T12:00:00Z"


def make_job(job_id="daily", **kw) -> Job:
    base = dict(
        id=job_id, name="Daily", kind="recurring", expression="rate(1 day)", timezone="UTC",
        prompt="do the thing", created_by=ALICE, updated_by=ALICE, created_at=AT, updated_at=AT,
    )
    base.update(kw)
    return Job(**base)


def make_rev(job: Job, rev=1, action="create") -> Revision:
    return Revision(job.id, rev, action, ALICE, AT, job.definition())


def make_check(job_id="chk-1") -> Job:
    spec = CheckSpec(code="return {}", session_id="s", context={"k": "v"}, max_fires=3)
    return make_job(job_id, check=spec, expression="rate(5 minutes)")


@pytest.fixture(params=["dynamodb", "mongo"])
def store(request):
    if request.param == "dynamodb":
        return JobStore(FakeDynamoDB(), "schedules")
    return MongoJobStore(FakeCollection())


# --- reads and create -----------------------------------------------------------------------


def test_create_get_round_trip(store):
    job = make_job(skill="s", notify=NotifyTarget("slack", channel="C1"), origin={"a": "b"})
    store.create(job, make_rev(job))
    assert store.get("daily") == job
    assert store.get("missing") is None
    assert store.latest_rev("daily") == 1
    (rev,) = store.revisions("daily")
    assert rev == make_rev(job)


def test_check_job_round_trip(store):
    job = make_check()
    store.create(job, make_rev(job))
    got = store.get("chk-1")
    assert got == job and got.is_check
    assert [j.id for j in store.list_jobs()] == ["chk-1"]


def test_duplicate_create_conflicts(store):
    job = make_job()
    store.create(job, make_rev(job))
    with pytest.raises(ConflictError):
        store.create(job, make_rev(job))
    assert len(store.revisions("daily")) == 1


def test_list_jobs_excludes_revisions_and_sorts(store):
    for jid in ("b", "a", "chk-z"):
        job = make_check(jid) if jid.startswith("chk") else make_job(jid)
        store.create(job, make_rev(job), activation=store.activation_seq())
    a = store.get("a")
    store.update(a.with_changes(prompt="x", version=2), make_rev(a, 2, "update"),
                 expected_version=1, expected_status=STATUS_ACTIVE)
    assert [j.id for j in store.list_jobs()] == ["a", "b", "chk-z"]
    assert [j.id for j in store.list_jobs(consistent=True)] == ["a", "b", "chk-z"]


def test_revisions_order_and_limit(store):
    job = make_job()
    store.create(job, make_rev(job))
    for n in (2, 3):
        cur = store.get("daily")
        store.update(cur.with_changes(version=n, prompt=f"p{n}"), make_rev(job, n, "update"),
                     expected_version=n - 1, expected_status=STATUS_ACTIVE)
    other = make_job("other")
    store.create(other, make_rev(other))
    assert [r.rev for r in store.revisions("daily")] == [3, 2, 1]
    assert [r.rev for r in store.revisions("daily", newest_first=False)] == [1, 2, 3]
    assert [r.rev for r in store.revisions("daily", limit=2)] == [3, 2]
    assert store.latest_rev("daily") == 3 and store.latest_rev("none") == 0


# --- update / delete ------------------------------------------------------------------------


def test_update_applies_edit_and_keeps_runtime_state(store):
    job = make_job(skill="s", expires_at="2031-01-01T00:00:00Z")
    store.create(job, make_rev(job))
    run = LastRun(AT, "ok", "sess")
    assert store.claim("daily", window="w1", last_run=run)
    edited = store.get("daily").with_changes(
        version=2, prompt="new", skill=None, expires_at=None, status=STATUS_PAUSED,
        updated_by=Actor("slack:U1", "agent"))
    store.update(edited, make_rev(job, 2, "update"), expected_version=1, expected_status=STATUS_ACTIVE)
    got = store.get("daily")
    assert (got.prompt, got.skill, got.expires_at, got.status, got.version) == (
        "new", None, None, STATUS_PAUSED, 2)
    assert got.enabled is False and got.fire_window == "w1" and got.last_run == run
    store.update(got.with_changes(version=3), make_rev(job, 3, "update"), expected_version=2,
                 expected_status=STATUS_PAUSED, clear_window=True)
    assert store.get("daily").fire_window is None and store.get("daily").last_run == run


def test_update_wrong_expectations_conflict(store):
    job = make_job()
    store.create(job, make_rev(job))
    nxt = job.with_changes(version=2)
    with pytest.raises(ConflictError):
        store.update(nxt, make_rev(job, 2), expected_version=7, expected_status=STATUS_ACTIVE)
    with pytest.raises(ConflictError):
        store.update(nxt, make_rev(job, 2), expected_version=1, expected_status=STATUS_PAUSED)
    ghost = make_job("ghost")
    with pytest.raises(ConflictError):
        store.update(ghost, make_rev(ghost, 2), expected_version=1, expected_status=STATUS_ACTIVE)
    assert store.get("daily").version == 1 and len(store.revisions("daily")) == 1
    assert store.get("ghost") is None
    # a revision number that exists already also loses, and writes nothing
    with pytest.raises(ConflictError):
        store.update(nxt, make_rev(job, 1), expected_version=1, expected_status=STATUS_ACTIVE)
    assert store.get("daily").version == 1


def test_activation_sequence(store):
    assert store.activation_seq() == 0
    seen = store.activation_seq()
    a = make_job("a")
    store.create(a, make_rev(a), activation=seen)
    assert store.activation_seq() == 1
    b = make_job("b")
    with pytest.raises(ConflictError):  # read before a's activation: stale
        store.create(b, make_rev(b), activation=seen)
    assert store.get("b") is None and store.activation_seq() == 1
    store.create(b, make_rev(b), activation=1)
    assert store.activation_seq() == 2
    paused = store.get("a").with_changes(version=2, status=STATUS_PAUSED)
    store.update(paused, make_rev(a, 2), expected_version=1, expected_status=STATUS_ACTIVE)
    assert store.activation_seq() == 2  # no activation passed: unchanged
    back = paused.with_changes(version=3, status=STATUS_ACTIVE)
    with pytest.raises(ConflictError):
        store.update(back, make_rev(a, 3), expected_version=2, expected_status=STATUS_PAUSED,
                     activation=0)
    store.update(back, make_rev(a, 3), expected_version=2, expected_status=STATUS_PAUSED,
                 activation=2)
    assert store.activation_seq() == 3 and store.get("a").status == STATUS_ACTIVE


def test_delete(store):
    job = make_job()
    store.create(job, make_rev(job))
    with pytest.raises(ConflictError):
        store.delete("daily", make_rev(job, 2, "delete"), expected_version=9)
    assert store.get("daily") is not None
    store.delete("daily", make_rev(job, 2, "delete"), expected_version=1)
    assert store.get("daily") is None and store.list_jobs() == []
    assert [r.rev for r in store.revisions("daily")] == [2, 1]  # history stays
    with pytest.raises(ConflictError):
        store.delete("daily", make_rev(job, 3, "delete"), expected_version=1)


def test_delete_check_job(store):
    job = make_check()
    store.create(job, make_rev(job))
    store.delete("chk-1", make_rev(job, 2, "delete"), expected_version=1)
    assert store.get("chk-1") is None


# --- runtime state --------------------------------------------------------------------------


def test_claim_once_per_window_in_order(store):
    job = make_job()
    store.create(job, make_rev(job))
    lr = LastRun(AT, "dispatched", "s1")
    assert store.claim("daily", window="2030-01-02", last_run=lr)
    assert not store.claim("daily", window="2030-01-02", last_run=lr)
    assert not store.claim("daily", window="2030-01-01", last_run=lr)  # late redelivery
    assert store.claim("daily", window="2030-01-03", last_run=lr)
    got = store.get("daily")
    assert got.fire_window == "2030-01-03" and got.last_run == lr
    assert not store.claim("gone", window="w", last_run=lr)


def test_claim_needs_active(store):
    job = make_job(status=STATUS_PAUSED)
    store.create(job, make_rev(job))
    assert not store.claim("daily", window="w", last_run=LastRun(AT, "x", "s"))


def test_record_run(store):
    job = make_job()
    store.create(job, make_rev(job))
    lr = LastRun(AT, "ok", "s", "manual")
    assert store.record_run("daily", lr) and store.get("daily").last_run == lr
    assert not store.record_run("gone", lr)


def test_set_sync(store):
    job = make_job()
    store.create(job, make_rev(job))
    assert store.set_sync("daily", version=1, state="unsynced", error="x" * 600)
    got = store.get("daily")
    assert got.sync_state == "unsynced" and got.sync_error == "x" * 500
    assert store.set_sync("daily", version=1, state="synced")
    got = store.get("daily")
    assert got.sync_state == "synced" and got.sync_error is None
    assert not store.set_sync("daily", version=2, state="pending")
    assert not store.set_sync("gone", version=1, state="pending")
    assert store.get("daily").sync_state == "synced"


def test_set_status(store):
    job = make_job()
    store.create(job, make_rev(job))
    assert not store.set_status("daily", STATUS_COMPLETED, expected=(STATUS_PAUSED,), version=1)
    assert not store.set_status("daily", STATUS_COMPLETED, expected=(STATUS_ACTIVE,), version=2)
    assert store.set_status("daily", STATUS_EXPIRED, expected=(STATUS_ACTIVE, STATUS_PAUSED), version=1)
    got = store.get("daily")
    assert got.status == STATUS_EXPIRED and got.enabled is False and got.version == 1
    assert not store.set_status("gone", STATUS_COMPLETED, expected=(STATUS_ACTIVE,), version=1)


def test_claim_manual_run(store):
    job = make_job()
    store.create(job, make_rev(job))
    assert store.claim_manual_run("daily", at="2030-01-01T12:00:00Z", not_since="2030-01-01T11:00:00Z")
    assert not store.claim_manual_run("daily", at="2030-01-01T12:00:30Z",
                                      not_since="2030-01-01T11:59:00Z")
    assert store.claim_manual_run("daily", at="2030-01-01T13:00:00Z", not_since="2030-01-01T12:30:00Z")
    assert store.get("daily").manual_run_at == "2030-01-01T13:00:00Z"
    assert not store.claim_manual_run("gone", at=AT, not_since=AT)


def test_save_check(store):
    job = make_check()
    store.create(job, make_rev(job))
    check = store.get("chk-1").check
    saved = store.save_check("chk-1", check.with_changes(fires=1, state={"n": 1.5}))
    assert saved.seq == 1 and saved.fires == 1
    got = store.get("chk-1")
    assert got.check.seq == 1 and got.check.state == {"n": 1.5} and got.status == STATUS_ACTIVE
    assert store.save_check("chk-1", check) is None  # stale seq: another firing wrote first
    done = store.save_check("chk-1", got.check.with_changes(outcome="done"), finish=True)
    assert done.seq == 2
    got = store.get("chk-1")
    assert got.status == STATUS_COMPLETED and got.enabled is False
    assert store.save_check("chk-1", got.check) is None  # no longer active
    assert store.save_check("chk-nope", check) is None


# --- Mongo specifics ------------------------------------------------------------------------


@pytest.fixture
def mongo():
    collection = FakeCollection()
    return MongoJobStore(collection), collection


def test_documents_share_a_pk_and_use_safe_ids(mongo):
    store, c = mongo
    job = make_job("my-job")
    store.create(job, make_rev(job), activation=0)
    assert set(c.docs) == {"my-job|job", "my-job|rev%23000001", "%23team|active-seq"}
    assert c.docs["my-job|job"]["pk"] == "my-job" and c.docs["my-job|job"]["item"]["id"] == "my-job"
    assert "batch" not in c.calls and "transaction" not in c.calls  # single-document writes only


def test_create_loses_to_an_existing_job_and_writes_no_revision(mongo):
    store, c = mongo
    job = make_job()
    store.create(job, make_rev(job))
    with pytest.raises(ConflictError):
        store.create(job.with_changes(prompt="other"), make_rev(job, 1))
    assert store.get("daily").prompt == "do the thing"
    assert len(store.revisions("daily")) == 1


def test_failed_create_leaves_only_the_sequence_moved(mongo):
    store, _ = mongo
    job = make_job()
    store.create(job, make_rev(job))
    with pytest.raises(ConflictError):
        store.create(job, make_rev(job), activation=0)  # duplicate id
    assert store.activation_seq() == 1  # advanced first; harmless (see the module docstring)


def test_two_racing_creates_have_one_winner(mongo):
    store, c = mongo
    job = make_job()
    loser = job.with_changes(prompt="loser")
    c.before_write = lambda: store.create(job, make_rev(job))  # the racer lands first
    with pytest.raises(ConflictError):
        store.create(loser, make_rev(loser))
    assert store.get("daily").prompt == "do the thing"


def test_a_crash_between_job_and_revision_is_tolerated(mongo):
    store, c = mongo
    job = make_job()
    store.create(job, make_rev(job))
    edited = job.with_changes(version=2, prompt="n")
    # the job write lands; the process dies before the revision row is written
    del c.docs["daily|rev%23000001"]
    assert store.latest_rev("daily") == 0 and store.get("daily") is not None
    store.update(edited, make_rev(job, 1, "update"), expected_version=1, expected_status=STATUS_ACTIVE)
    assert store.get("daily").prompt == "n" and store.latest_rev("daily") == 1  # a retry fills the gap
    store._put_revision(make_rev(job, 1, "update"))  # the revision write is idempotent
    assert len(store.revisions("daily")) == 1


def test_version_race_in_runtime_write_retries_on_fresh_state(mongo):
    store, c = mongo
    job = make_job()
    store.create(job, make_rev(job))
    racer = LastRun(AT, "ok", "racer")
    c.before_write = lambda: store.record_run("daily", racer)  # lands between our read and replace
    assert store.set_sync("daily", version=1, state="synced")
    got = store.get("daily")
    assert got.sync_state == "synced" and got.last_run == racer  # neither write was lost


def test_race_that_invalidates_the_condition_loses(mongo):
    store, c = mongo
    job = make_job()
    store.create(job, make_rev(job))
    lr = LastRun(AT, "ok", "s")
    c.before_write = lambda: store.claim("daily", window="w2", last_run=lr)
    assert not store.claim("daily", window="w2", last_run=lr)
    assert store.get("daily").fire_window == "w2"


def test_update_retries_after_a_runtime_write_but_conflicts_on_an_edit(mongo):
    store, c = mongo
    job = make_job()
    store.create(job, make_rev(job))
    c.before_write = lambda: store.claim("daily", window="w", last_run=LastRun(AT, "ok", "s"))
    store.update(job.with_changes(version=2, prompt="n"), make_rev(job, 2),
                 expected_version=1, expected_status=STATUS_ACTIVE)
    got = store.get("daily")
    assert got.prompt == "n" and got.fire_window == "w"  # the claim survived the edit
    c.before_write = lambda: store.update(
        got.with_changes(version=3), make_rev(job, 3), expected_version=2,
        expected_status=STATUS_ACTIVE)
    with pytest.raises(ConflictError):
        store.update(got.with_changes(version=3, prompt="lost"), make_rev(job, 3),
                     expected_version=2, expected_status=STATUS_ACTIVE)
    assert store.get("daily").prompt == "n" and store.get("daily").version == 3


def test_open_job_store_uses_the_mongo_collection(monkeypatch):
    seen = {}
    collection = FakeCollection()

    def fake(name, env):
        seen["args"] = (name, dict(env))
        return collection

    monkeypatch.setattr(jobstore_mongo, "_mongo_collection", fake)
    env = {"STRANDLY_TABLE_BACKEND": "mongo", "STRANDLY_MONGO_URI": "mongodb://x"}
    store = open_job_store("schedules", env=env)
    assert isinstance(store, MongoJobStore) and seen["args"] == ("schedules", env)


def test_service_opens_the_mongo_store_when_selected(monkeypatch):
    from strandly.ops.schedules import service

    monkeypatch.setenv("STRANDLY_TABLE_BACKEND", "mongo")
    monkeypatch.setattr(jobstore_mongo, "_mongo_collection", lambda name, env: FakeCollection())
    settings = service.ScheduleSettings.from_env(
        {"STRANDLY_PLATFORM": "local", "STRANDLY_SCHEDULES_TABLE": "schedules"})
    assert isinstance(service._open_store(settings), MongoJobStore)
