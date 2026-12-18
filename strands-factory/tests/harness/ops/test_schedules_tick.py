"""The tick scheduler (local / azure): what is due fires once, through ``ScheduleService.fire``."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

from strandly.ops.schedules import tick
from strandly.ops.schedules.model import KIND_ONCE, STATUS_ACTIVE, STATUS_PAUSED
from strandly.ops.schedules.service import ScheduleSettings
from strandly.ops.schedules.timer import TickTimer

NOW = datetime(2026, 1, 1, 12, 0, 20, tzinfo=timezone.utc)
LOOKBACK = timedelta(seconds=150)


def _job(expression, *, kind="recurring", status=STATUS_ACTIVE, job_id="j", created="2026-01-01T00:00:00+00:00"):
    from strandly.ops.schedules import expressions

    class Job(SimpleNamespace):
        def parsed(self):
            return expressions.parse(self.expression)

        def rate_anchor(self):
            return datetime.fromisoformat(self.created_at)

        def next_runs(self, after, count=5):
            expr = self.parsed()
            if self.kind == KIND_ONCE:
                return expr.next_runs("UTC", after, count)
            return expr.next_runs("UTC", after, count, anchor=self.rate_anchor() if expr.rate_seconds else None)

    return Job(id=job_id, kind=kind, expression=expression, timezone="UTC", status=status, created_at=created)


def test_a_cron_job_comes_due_at_its_latest_occurrence_in_the_window():
    job = _job("cron(* * * * ? *)")
    assert tick.due_time(job, NOW, LOOKBACK) == datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_a_job_with_nothing_in_the_window_is_not_due():
    job = _job("cron(30 3 * * ? *)")
    assert tick.due_time(job, NOW, LOOKBACK) is None


def test_a_rate_job_follows_its_anchored_phase():
    job = _job("rate(5 minutes)", created="2026-01-01T11:55:00+00:00")
    assert tick.due_time(job, NOW, LOOKBACK) == datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)


def test_a_once_job_is_due_from_its_time_on():
    job = _job("at(2026-01-01T11:59:00)", kind=KIND_ONCE)
    assert tick.due_time(job, NOW, LOOKBACK) == datetime(2026, 1, 1, 11, 59, tzinfo=timezone.utc)
    future = _job("at(2026-01-01T13:00:00)", kind=KIND_ONCE)
    assert tick.due_time(future, NOW, LOOKBACK) is None


class _Store:
    def __init__(self, jobs):
        self.jobs = jobs

    def list_jobs(self, consistent=False):
        return self.jobs


class _Service:
    def __init__(self, jobs):
        self.store = _Store(jobs)
        self.fired = []

    def now(self):
        return NOW

    def fire(self, job_id, *, scheduled_time=None, late=False, deadline=None):
        self.fired.append((job_id, scheduled_time, late))
        return "dispatched"


def test_run_once_fires_active_due_jobs_only_and_survives_a_failing_job():
    jobs = [
        _job("cron(* * * * ? *)", job_id="due"),
        _job("cron(* * * * ? *)", job_id="paused", status=STATUS_PAUSED),
        _job("cron(30 3 * * ? *)", job_id="later"),
        _job("at(2026-01-01T10:00:00)", kind=KIND_ONCE, job_id="missed"),
    ]
    service = _Service(jobs)
    out = tick.run_once(service, now=NOW, lookback=LOOKBACK)
    assert out == {"due": "dispatched", "missed": "dispatched"}
    assert service.fired == [
        ("due", "2026-01-01T12:00:00Z", False),
        ("missed", "2026-01-01T10:00:00Z", True),  # long past: runs late, once
    ]

    class Boom(_Service):
        def fire(self, *a, **k):
            raise RuntimeError("x")

    assert tick.run_once(Boom(jobs[:1]), now=NOW, lookback=LOOKBACK) == {"due": "error"}


def test_the_tick_timer_is_always_in_step():
    timer = TickTimer(_Store([SimpleNamespace(id="a"), SimpleNamespace(id="b")]))
    job = _job("rate(5 minutes)")
    timer.upsert(job)
    assert timer.delete("a") is True and timer.names() == ["a", "b"]
    assert timer.drifted(job, timer.get("a")) is False


def test_settings_off_aws_need_only_the_table():
    assert ScheduleSettings.from_env({"STRANDLY_PLATFORM": "local"}) is None
    local = ScheduleSettings.from_env({"STRANDLY_PLATFORM": "local", "STRANDLY_SCHEDULES_TABLE": "t"})
    assert local and local.platform == "local" and local.target_arn == ""
    # AWS still needs the group, target and role.
    assert ScheduleSettings.from_env({"STRANDLY_SCHEDULES_TABLE": "t"}) is None
