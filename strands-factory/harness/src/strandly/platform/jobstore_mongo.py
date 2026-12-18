"""The scheduled-jobs store on any MongoDB-wire-protocol server: :class:`MongoJobStore` is a drop-in
for :class:`strandly.ops.schedules.store.JobStore` (same methods, return values and
:class:`~strandly.ops.schedules.store.ConflictError`), like :class:`~strandly.platform.jobstore_cosmos.CosmosJobStore`.
Targets FerretDB 2.x (Postgres + DocumentDB) locally, Cosmos DB for MongoDB vCore and Amazon DocumentDB.

Layout (one collection, built by :func:`strandly.platform.tables._mongo_collection`): documents
``{"_id": "<job id>|<sk>", "pk": <job id>, "sk": <sk>, "item": <the DynamoDB-shaped item>, "v": <int>}``
for the job (``sk`` = ``job`` / ``check``), each revision (``rev#000001``) and the activation sequence
(``pk = "#team"``). ``v`` is bumped by every write and is the optimistic-concurrency token.

NO MULTI-DOCUMENT TRANSACTIONS. FerretDB does not honour them (a duplicate-key error inside a
pymongo transaction left earlier inserts committed), and the other targets are not uniform about
them, so a definition change (job write + revision) is two single-document writes, ordered so a race
has exactly one winner and a crash between them loses nothing important:

1. the job document is written conditionally (insert-if-absent for ``create``; replace filtered on
   ``{_id, v}`` for ``update``/``delete``): exactly one racing writer matches, the rest see a stale
   ``v`` and re-read (or raise ``ConflictError``);
   (A cheap pre-check refuses an edit whose revision number already exists, before any write.)
2. the revision document is then upserted by its ``_id`` (job id + revision number), so a retry is
   idempotent and only the winner of step 1 ever writes it.

The trade-off: a process that dies between 1 and 2 leaves the job edited with no revision row. The
audit trail has a gap (the next edit takes that revision number, since :meth:`latest_rev` counts
rows), nothing is double-applied and the job itself is consistent. Cosmos' single-partition batch
does not have this window; DynamoDB's ``TransactWriteItems`` neither.

The activation sequence advances FIRST, as in Cosmos: a version-filtered replace of its one
document (insert-if-absent when it does not exist yet), failing with ``ConflictError`` if it is not
the value the caller read. Conditions the DynamoDB store expresses as ``ConditionExpression`` are
checked here in Python on a read of the job, followed by a replace filtered on ``v``; a miss is
retried from a fresh read, so the condition is always evaluated on the latest state.

Deviations from :class:`JobStore`: ``list_jobs(consistent=)`` is accepted and ignored; if a
runtime-state write loses the ``v`` race more than ``_ATTEMPTS`` times in a row it reports the lost
condition (``False`` / ``None``) rather than raising.
"""

from __future__ import annotations

import os
import re
from collections.abc import Callable, Mapping
from typing import Any
from urllib.parse import quote

from strandly.ops.schedules.model import (
    CHECK_ID_PREFIX,
    CHECK_SK,
    JOB_SK,
    REV_PREFIX,
    STATUS_ACTIVE,
    STATUS_COMPLETED,
    CheckSpec,
    Job,
    LastRun,
    Revision,
)
from strandly.ops.schedules.store import (
    _EDIT_FIELDS,
    _OPTIONAL_EDIT_FIELDS,
    QUOTA_KEY,
    ConflictError,
)
from strandly.platform.tables import _mongo_collection

_ATTEMPTS = 5


def _doc_id(pk: str, sk: str) -> str:
    return f"{quote(pk, safe='')}|{quote(sk, safe='')}"


def _doc(item: dict[str, Any]) -> dict[str, Any]:
    return {"pk": item["id"], "sk": item["sk"], "item": item}


def _is_duplicate(error: BaseException) -> bool:
    return type(error).__name__ == "DuplicateKeyError"


class MongoJobStore:
    """Mongo access for jobs and their revisions (``collection`` is a ``pymongo`` ``Collection``)."""

    def __init__(self, collection: Any) -> None:
        self._c = collection

    # --- plumbing ---------------------------------------------------------------------------

    @staticmethod
    def _sk(job_id: str) -> str:
        return CHECK_SK if job_id.startswith(CHECK_ID_PREFIX) else JOB_SK

    def _read(self, pk: str, sk: str) -> tuple[dict[str, Any] | None, int | None]:
        doc = self._c.find_one({"_id": _doc_id(pk, sk)})
        return (doc["item"], doc.get("v", 0)) if doc else (None, None)

    def _insert(self, item: dict[str, Any]) -> bool:
        """Create a document; ``False`` if it already exists."""
        try:
            self._c.insert_one({"_id": _doc_id(item["id"], item["sk"]), "v": 1, **_doc(item)})
        except Exception as e:  # noqa: BLE001
            if _is_duplicate(e):
                return False
            raise
        return True

    def _replace(self, item: dict[str, Any], version: int | None) -> bool:
        """Replace a document if its ``v`` still matches; ``False`` if it changed or is gone."""
        result = self._c.update_one(
            {"_id": _doc_id(item["id"], item["sk"]), "v": version},
            {"$set": _doc(item), "$inc": {"v": 1}},
        )
        return result.matched_count == 1

    def _put_revision(self, revision: Revision) -> None:
        """Idempotently write a revision row (keyed by job id and revision number)."""
        item = revision.to_item()
        self._c.update_one(
            {"_id": _doc_id(item["id"], item["sk"])},
            {"$set": _doc(item), "$inc": {"v": 1}},
            upsert=True,
        )

    def _rev_exists(self, revision: Revision) -> bool:
        item = revision.to_item()
        return self._c.find_one({"_id": _doc_id(item["id"], item["sk"])}) is not None

    # --- reads ------------------------------------------------------------------------------

    def get(self, job_id: str) -> Job | None:
        item, _ = self._read(job_id, self._sk(job_id))
        return Job.from_item(item) if item else None

    def list_jobs(self, *, consistent: bool = False) -> list[Job]:
        """Every job item, check jobs included (revisions and the activation item have other
        sort keys)."""
        docs = self._c.find({"sk": {"$in": [JOB_SK, CHECK_SK]}})
        return sorted((Job.from_item(d["item"]) for d in docs), key=lambda j: j.id)

    def revisions(
        self, job_id: str, *, newest_first: bool = True, limit: int | None = None
    ) -> list[Revision]:
        cursor = self._c.find({"pk": job_id, "sk": {"$regex": "^" + re.escape(REV_PREFIX)}})
        cursor = cursor.sort("sk", -1 if newest_first else 1)
        if limit:
            cursor = cursor.limit(int(limit))
        return [Revision.from_item(d["item"]) for d in cursor]

    def latest_rev(self, job_id: str) -> int:
        revs = self.revisions(job_id, limit=1)
        return revs[0].rev if revs else 0

    def activation_seq(self) -> int:
        """The activation sequence; read it before counting active jobs for the team's cap."""
        item, _ = self._read(*QUOTA_KEY)
        return int(item.get("seq", 0)) if item else 0

    # --- definition writes (job first, then its revision) -----------------------------------

    def _advance(self, seen: int) -> None:
        """Advance the activation sequence from ``seen``; ``ConflictError`` if it moved."""
        pk, sk = QUOTA_KEY
        item, version = self._read(pk, sk)
        new = {"id": pk, "sk": sk, "seq": seen + 1}
        if item is None:
            if not self._insert(new):
                raise ConflictError("activation sequence moved")
        elif int(item.get("seq", 0)) != seen or not self._replace(new, version):
            raise ConflictError("activation sequence moved")

    def create(self, job: Job, revision: Revision, *, activation: int | None = None) -> None:
        """Write a new job; ``activation`` (the sequence read before the cap check) also advances
        the activation sequence."""
        if activation is not None:
            self._advance(activation)
        if not self._insert(job.to_item()):
            raise ConflictError(f"job {job.id!r} already exists")
        self._put_revision(revision)

    def update(
        self,
        job: Job,
        revision: Revision,
        *,
        expected_version: int,
        expected_status: str,
        clear_window: bool = False,
        activation: int | None = None,
    ) -> None:
        """Write an edit; ``clear_window`` also forgets the last fire window taken, and
        ``activation`` advances the activation sequence as :meth:`create` does."""
        new = job.to_item()
        advanced = activation is None
        if self._rev_exists(revision):  # a lost race for this revision number: write nothing
            raise ConflictError(f"revision {revision.rev} of {job.id!r} already exists")
        for _ in range(_ATTEMPTS):
            current, version = self._read(job.id, self._sk(job.id))
            if (
                current is None
                or current.get("version") != expected_version
                or current.get("status") != expected_status
            ):
                raise ConflictError(f"job {job.id!r} changed since it was read")
            if not advanced:
                self._advance(activation)  # type: ignore[arg-type]
                advanced = True
            edited = dict(current)
            edited.update({f: new[f] for f in _EDIT_FIELDS if f in new})
            for f in _OPTIONAL_EDIT_FIELDS:
                if f not in new:
                    edited.pop(f, None)
            if clear_window:
                edited.pop("fire_window", None)
            if self._replace(edited, version):
                self._put_revision(revision)
                return
        raise ConflictError(f"job {job.id!r} is changing too fast to update")

    def delete(self, job_id: str, revision: Revision, *, expected_version: int) -> None:
        if self._rev_exists(revision):
            raise ConflictError(f"revision {revision.rev} of {job_id!r} already exists")
        for _ in range(_ATTEMPTS):
            current, version = self._read(job_id, self._sk(job_id))
            if current is None or current.get("version") != expected_version:
                raise ConflictError(f"job {job_id!r} changed since it was read")
            deleted = self._c.delete_one({"_id": _doc_id(job_id, current["sk"]), "v": version})
            if deleted.deleted_count == 1:
                self._put_revision(revision)
                return
        raise ConflictError(f"job {job_id!r} is changing too fast to delete")

    # --- runtime state ----------------------------------------------------------------------

    def _mutate(
        self, job_id: str, apply: Callable[[dict[str, Any]], dict[str, Any] | None]
    ) -> bool:
        """Read the job, let ``apply`` return the new item (``None`` = condition not met), and
        replace it if the version still matches, re-reading and re-checking if it does not."""
        for _ in range(_ATTEMPTS):
            item, version = self._read(job_id, self._sk(job_id))
            if item is None:
                return False
            new = apply(item)
            if new is None:
                return False
            if self._replace(new, version):
                return True
        return False

    def set_sync(self, job_id: str, *, version: int, state: str, error: str | None = None) -> bool:
        """Record the Scheduler sync outcome, unless the job has been edited since."""

        def apply(item: dict[str, Any]) -> dict[str, Any] | None:
            if item.get("version") != version:
                return None
            new = {**item, "sync_state": state}
            if error:
                new["sync_error"] = error[:500]
            else:
                new.pop("sync_error", None)
            return new

        return self._mutate(job_id, apply)

    def save_check(self, job_id: str, check: CheckSpec, *, finish: bool = False) -> CheckSpec | None:
        """Write a check job's running state over ``check.seq`` (``finish`` also completes the
        job); ``None`` if the job is gone, no longer active, or another firing wrote first."""
        new_check = check.with_changes(seq=check.seq + 1)

        def apply(item: dict[str, Any]) -> dict[str, Any] | None:
            if item.get("status") != STATUS_ACTIVE or item.get("check_seq") != check.seq:
                return None
            new = {**item, "check": new_check.to_item(), "check_seq": new_check.seq}
            if finish:
                new.update(status=STATUS_COMPLETED, enabled=False)
            return new

        return new_check if self._mutate(job_id, apply) else None

    def claim(self, job_id: str, *, window: str, last_run: LastRun) -> bool:
        """Take the fire ``window`` for an active job; ``False`` if the job is not active or the
        last window taken is not earlier (so a window dispatches at most once, and a late
        redelivery of an older one not at all). Windows of one schedule sort in time order."""

        def apply(item: dict[str, Any]) -> dict[str, Any] | None:
            taken = item.get("fire_window")
            if item.get("status") != STATUS_ACTIVE or (taken is not None and not taken < window):
                return None
            return {**item, "fire_window": window, "last_run": last_run.to_item()}

        return self._mutate(job_id, apply)

    def record_run(self, job_id: str, last_run: LastRun) -> bool:
        return self._mutate(job_id, lambda item: {**item, "last_run": last_run.to_item()})

    def set_status(
        self, job_id: str, status: str, *, expected: tuple[str, ...], version: int
    ) -> bool:
        """Move a job to a terminal runtime status (completed / expired) without a revision,
        unless it was edited since ``version`` was read."""

        def apply(item: dict[str, Any]) -> dict[str, Any] | None:
            if item.get("status") not in expected or item.get("version") != version:
                return None
            return {**item, "status": status, "enabled": status == STATUS_ACTIVE}

        return self._mutate(job_id, apply)

    def claim_manual_run(self, job_id: str, *, at: str, not_since: str) -> bool:
        """Record a manual run at ``at``; ``False`` if one was recorded at or after ``not_since``
        (ISO UTC strings sort in time order)."""

        def apply(item: dict[str, Any]) -> dict[str, Any] | None:
            last = item.get("manual_run_at")
            if last is not None and not last < not_since:
                return None
            return {**item, "manual_run_at": at}

        return self._mutate(job_id, apply)


def open_job_store(table_name: str, *, env: Mapping[str, str] | None = None) -> MongoJobStore:
    """A :class:`MongoJobStore` over the collection ``table_name`` (``STRANDLY_MONGO_URI`` /
    ``STRANDLY_MONGO_DATABASE`` as for :func:`strandly.platform.tables.open_table`)."""
    environ = env if env is not None else os.environ
    return MongoJobStore(_mongo_collection(table_name, environ))


__all__ = ["MongoJobStore", "open_job_store"]
