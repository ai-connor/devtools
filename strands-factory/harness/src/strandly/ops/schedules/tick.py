"""The scheduler for the ``local`` and ``azure`` platforms: fire the jobs that are due.

On AWS each job is an EventBridge Scheduler schedule that invokes the invoker Lambda. Neither
Docker Compose nor Azure has that, so the jobs table is the only schedule and a periodic tick fires
what is due, through the same :meth:`ScheduleService.fire` the Lambda uses:

* ``local``: ``python -m strandly.ops.schedules.tick`` loops (a ``scheduler`` service in Compose).
* ``azure``: a Container Apps Job on a one-minute cron runs ``... tick --once``.

A tick fires the latest occurrence of each active job in the lookback window and passes its time as
``scheduled_time``, so the service's fire-window claim makes a repeated or overlapping tick (a slow
launch, two replicas, a restart) fire a job at most once per occurrence. Fires are at the tick's
granularity (about a minute), not EventBridge's. Check jobs need the AWS check-runner Lambda, so
on these platforms they report their error instead of running.
"""

from __future__ import annotations

import argparse
import logging
import time
from collections.abc import Sequence
from datetime import datetime, timedelta

from strandly.ops.schedules.expressions import ExpressionError
from strandly.ops.schedules.model import KIND_ONCE, STATUS_ACTIVE, Job, iso, utcnow
from strandly.ops.schedules.service import ScheduleService, ScheduleSettings

logger = logging.getLogger(__name__)

DEFAULT_INTERVAL_S = 30
DEFAULT_RECONCILE_EVERY_S = 3600
# How far back a tick looks for a missed occurrence: a few ticks, so a slow or skipped one is caught.
MIN_LOOKBACK = timedelta(seconds=150)


def due_time(job: Job, now: datetime, lookback: timedelta) -> datetime | None:
    """When ``job`` last came due within ``(now - lookback, now]``, or ``None``."""
    try:
        if job.kind == KIND_ONCE:
            at = job.parsed().at_time(job.timezone)
            return at if at <= now else None
        runs = job.next_runs(now - lookback, 50)
    except ExpressionError:
        logger.warning("tick: job %r has an unusable schedule; skipped", job.id)
        return None
    past = [run for run in runs if run <= now]
    return past[-1] if past else None


def run_once(service: ScheduleService, *, now: datetime | None = None, lookback: timedelta = MIN_LOOKBACK) -> dict[str, str]:
    """Fire every active job that is due; the outcome of each fire by job id. Never raises."""
    now = now or service.now()
    outcomes: dict[str, str] = {}
    try:
        jobs = service.store.list_jobs(consistent=True)
    except Exception:  # noqa: BLE001 - the next tick retries
        logger.exception("tick: listing jobs failed")
        return outcomes
    for job in jobs:
        if job.status != STATUS_ACTIVE:
            continue
        when = due_time(job, now, lookback)
        if when is None:
            continue
        # A once job whose time passed long ago (the scheduler was down) runs late, once.
        late = job.kind == KIND_ONCE and now - when > lookback
        try:
            outcomes[job.id] = service.fire(job.id, scheduled_time=iso(when), late=late)
        except Exception:  # noqa: BLE001 - one bad job never stops the tick
            logger.exception("tick: firing %r failed", job.id)
            outcomes[job.id] = "error"
    fired = {k: v for k, v in outcomes.items() if v != "duplicate"}
    if fired:
        logger.info("tick: %s", fired)
    return outcomes


def reconcile(service: ScheduleService) -> None:
    """Settle expired and past once jobs and purge ended checks (the hourly tick on AWS)."""
    try:
        report = service.reconcile(max_late=1)
        if report.as_dict():
            logger.info("tick: reconcile %s", report.as_dict())
    except Exception:  # noqa: BLE001 - the next pass retries
        logger.exception("tick: reconcile failed")


def build_service() -> ScheduleService | None:
    settings = ScheduleSettings.from_env()
    return ScheduleService.from_settings(settings) if settings else None


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Fire the scheduled jobs that are due.")
    parser.add_argument("--once", action="store_true", help="one tick, then exit (for a cron-triggered job)")
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL_S, help="seconds between ticks")
    parser.add_argument("--reconcile-every", type=int, default=DEFAULT_RECONCILE_EVERY_S)
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    service = build_service()
    if service is None:
        logger.error("tick: STRANDLY_SCHEDULES_TABLE is not set; nothing to schedule")
        return 2
    lookback = max(MIN_LOOKBACK, timedelta(seconds=args.interval * 2.5))
    if args.once:
        run_once(service, lookback=lookback)
        if utcnow().minute == 0:  # a one-minute cron: reconcile at the top of the hour
            reconcile(service)
        return 0
    last_reconcile = float("-inf")
    while True:
        started = time.monotonic()
        if started - last_reconcile >= args.reconcile_every:
            reconcile(service)
            last_reconcile = started
        run_once(service, lookback=lookback)
        time.sleep(max(1.0, args.interval - (time.monotonic() - started)))


if __name__ == "__main__":
    raise SystemExit(main())
