"""The scheduled-jobs store on Azure Cosmos DB for NoSQL: :class:`CosmosJobStore` is a drop-in for
:class:`strandly.ops.schedules.store.JobStore` (same methods, return values and
:class:`~strandly.ops.schedules.store.ConflictError`); :func:`open_job_store` builds it.

Layout (one container, partition key ``/pk``; see :func:`strandly.platform.tables._cosmos_container`):

* ``pk`` is the job id, so a job item and all its revisions share one logical partition and a
  definition change (job write + revision) is ONE transactional batch, conditional on the job
  document's etag. Cosmos cannot join two partitions in a batch.
* The document is ``{"id": <quoted sk>, "pk": <job id>, "item": <the DynamoDB-shaped item>}``. The
  item keeps its own ``id``/``sk`` attributes, so ``Job.from_item``/``Revision.from_item`` work
  unchanged and nothing collides with Cosmos' ``id``/``_etag``/``_ts``. The document id is the
  item's sort key percent-encoded (Cosmos forbids ``#`` in an id): ``job``, ``check``,
  ``rev%23000001``.
* The activation sequence is global, so it lives in its own partition (``pk = "#team"``) and cannot
  join a batch.

Ordering of a write that carries ``activation=``: the sequence is advanced FIRST (an etag-conditional
replace of its one document, failing with ``ConflictError`` if it is not the value the caller read),
then the batch runs. If the batch then fails, the sequence has merely moved, which makes a
concurrent activator retry once and nothing else; the reverse order could leave a job active without
the sequence having moved, defeating the cap's race protection. The job is read and its condition
checked before the sequence is advanced, so a plain version/status conflict does not move it.

Conditions the DynamoDB store expresses as ``ConditionExpression`` are checked here in Python on a
read of the job, followed by a replace with ``If-Match: <etag>``. A 412 (another writer got in) is
retried from a fresh read, so the condition is always evaluated on the latest state.

Deviations from :class:`JobStore`: ``list_jobs(consistent=)`` is accepted and ignored (Cosmos reads
use the account's consistency level, session by default, which reads this process's own writes); if a
runtime-state write (``claim``, ``set_sync`` ...) loses the etag race more than ``_ATTEMPTS`` times
in a row it reports the lost condition (``False`` / ``None``) rather than raising.
"""

from __future__ import annotations

import os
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
from strandly.platform.tables import _cosmos_container, _if_not_modified, _status

_ATTEMPTS = 5


def _doc_id(sk: str) -> str:
    return quote(sk, safe="")


def _doc(item: dict[str, Any]) -> dict[str, Any]:
    return {"id": _doc_id(item["sk"]), "pk": item["id"], "item": item}


def _failed_status(error: BaseException) -> int | None:
    """The HTTP status of the operation that failed (a batch's other operations report 424)."""
    for response in getattr(error, "operation_responses", None) or ():
        code = response.get("statusCode") if isinstance(response, dict) else None
        if isinstance(code, int) and code not in (424, 200, 201, 204):
            return code
    return _status(error)


class CosmosJobStore:
    """Cosmos access for jobs and their revisions (``container`` is an ``azure.cosmos``
    ``ContainerProxy``)."""

    def __init__(self, container: Any) -> None:
        self._c = container

    # --- plumbing ---------------------------------------------------------------------------

    @staticmethod
    def _sk(job_id: str) -> str:
        return CHECK_SK if job_id.startswith(CHECK_ID_PREFIX) else JOB_SK

    def _read(self, pk: str, sk: str) -> tuple[dict[str, Any] | None, str | None]:
        try:
            doc = self._c.read_item(item=_doc_id(sk), partition_key=pk)
        except Exception as e:  # noqa: BLE001 - only 404 means "absent"
            if _status(e) == 404:
                return None, None
            raise
        return doc["item"], doc.get("_etag")

    def _query(self, sql: str, params: dict[str, Any], pk: str | None) -> list[dict[str, Any]]:
        kwargs: dict[str, Any] = (
            {"partition_key": pk} if pk is not None else {"enable_cross_partition_query": True}
        )
        parameters = [{"name": k, "value": v} for k, v in params.items()]
        return [d["item"] for d in self._c.query_items(query=sql, parameters=parameters, **kwargs)]

    def _replace(self, item: dict[str, Any], etag: str | None) -> bool:
        """Replace a document if its etag still matches; ``False`` if it changed or is gone."""
        doc = _doc(item)
        try:
            self._c.replace_item(
                item=doc["id"], body=doc, etag=etag, match_condition=_if_not_modified()
            )
        except Exception as e:  # noqa: BLE001
            if _status(e) in (404, 412):
                return False
            raise
        return True

    def _batch(self, pk: str, operations: list[tuple[Any, ...]]) -> str:
        """Run a transactional batch: ``"ok"``, ``"stale"`` (a precondition failed: re-read) or
        ``"exists"`` (a create hit an existing document)."""
        try:
            self._c.execute_item_batch(batch_operations=operations, partition_key=pk)
        except Exception as e:  # noqa: BLE001
            status = _failed_status(e)
            if status == 409:
                return "exists"
            if status in (404, 412):
                return "stale"
            raise
        return "ok"

    # --- reads ------------------------------------------------------------------------------

    def get(self, job_id: str) -> Job | None:
        item, _ = self._read(job_id, self._sk(job_id))
        return Job.from_item(item) if item else None

    def list_jobs(self, *, consistent: bool = False) -> list[Job]:
        """Every job item, check jobs included (a cross-partition query; revisions and the
        activation item have other document ids)."""
        items = self._query(
            "SELECT * FROM c WHERE c.id IN (@job, @check)",
            {"@job": _doc_id(JOB_SK), "@check": _doc_id(CHECK_SK)},
            None,
        )
        return sorted((Job.from_item(i) for i in items), key=lambda j: j.id)

    def revisions(
        self, job_id: str, *, newest_first: bool = True, limit: int | None = None
    ) -> list[Revision]:
        top = f"TOP {int(limit)} " if limit else ""
        order = "DESC" if newest_first else "ASC"
        items = self._query(
            f"SELECT {top}* FROM c WHERE c.pk = @pk AND STARTSWITH(c.id, @prefix) "
            f"ORDER BY c.id {order}",
            {"@pk": job_id, "@prefix": _doc_id(REV_PREFIX)},
            job_id,
        )
        return [Revision.from_item(i) for i in items]

    def latest_rev(self, job_id: str) -> int:
        revs = self.revisions(job_id, limit=1)
        return revs[0].rev if revs else 0

    def activation_seq(self) -> int:
        """The activation sequence; read it before counting active jobs for the team's cap."""
        item, _ = self._read(*QUOTA_KEY)
        return int(item.get("seq", 0)) if item else 0

    # --- definition writes (job + revision, one batch) --------------------------------------

    def _advance(self, seen: int) -> None:
        """Advance the activation sequence from ``seen``; ``ConflictError`` if it moved."""
        pk, sk = QUOTA_KEY
        item, etag = self._read(pk, sk)
        new = {"id": pk, "sk": sk, "seq": seen + 1}
        if item is None:
            try:
                self._c.create_item(_doc(new))
            except Exception as e:  # noqa: BLE001
                if _status(e) == 409:
                    raise ConflictError("activation sequence moved") from e
                raise
        elif int(item.get("seq", 0)) != seen or not self._replace(new, etag):
            raise ConflictError("activation sequence moved")

    def create(self, job: Job, revision: Revision, *, activation: int | None = None) -> None:
        """Write a new job; ``activation`` (the sequence read before the cap check) also advances
        the activation sequence."""
        if activation is not None:
            self._advance(activation)
        ops = [("create", (_doc(job.to_item()),)), ("create", (_doc(revision.to_item()),))]
        if self._batch(job.id, ops) != "ok":
            raise ConflictError(f"job {job.id!r} (or its revision) already exists")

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
        for _ in range(_ATTEMPTS):
            current, etag = self._read(job.id, self._sk(job.id))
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
            ops = [
                ("replace", (_doc_id(current["sk"]), _doc(edited)), {"if_match_etag": etag}),
                ("create", (_doc(revision.to_item()),)),
            ]
            outcome = self._batch(job.id, ops)
            if outcome == "ok":
                return
            if outcome == "exists":
                raise ConflictError(f"revision {revision.rev} of {job.id!r} already exists")
        raise ConflictError(f"job {job.id!r} is changing too fast to update")

    def delete(self, job_id: str, revision: Revision, *, expected_version: int) -> None:
        for _ in range(_ATTEMPTS):
            current, etag = self._read(job_id, self._sk(job_id))
            if current is None or current.get("version") != expected_version:
                raise ConflictError(f"job {job_id!r} changed since it was read")
            ops = [
                ("delete", (_doc_id(current["sk"]),), {"if_match_etag": etag}),
                ("create", (_doc(revision.to_item()),)),
            ]
            outcome = self._batch(job_id, ops)
            if outcome == "ok":
                return
            if outcome == "exists":
                raise ConflictError(f"revision {revision.rev} of {job_id!r} already exists")
        raise ConflictError(f"job {job_id!r} is changing too fast to delete")

    # --- runtime state ----------------------------------------------------------------------

    def _mutate(
        self, job_id: str, apply: Callable[[dict[str, Any]], dict[str, Any] | None]
    ) -> bool:
        """Read the job, let ``apply`` return the new item (``None`` = condition not met), and
        replace it if the etag still matches, re-reading and re-checking if it does not."""
        for _ in range(_ATTEMPTS):
            item, etag = self._read(job_id, self._sk(job_id))
            if item is None:
                return False
            new = apply(item)
            if new is None:
                return False
            if self._replace(new, etag):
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


def open_job_store(table_name: str, *, env: Mapping[str, str] | None = None) -> CosmosJobStore:
    """A :class:`CosmosJobStore` over the Cosmos container ``table_name`` (partition key ``/pk``;
    ``STRANDLY_COSMOS_*`` as for :func:`strandly.platform.tables.open_table`)."""
    environ = env if env is not None else os.environ
    return CosmosJobStore(_cosmos_container(table_name, environ))


__all__ = ["CosmosJobStore", "open_job_store"]
