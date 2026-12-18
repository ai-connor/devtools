"""The Mongo stores against a real server (FerretDB, DocumentDB, Cosmos for MongoDB, ...).

Skipped unless ``pymongo`` is installed and ``STRANDLY_TEST_MONGO_URI`` points at a server, e.g.
``mongodb://user:pass@127.0.0.1:27017/?authMechanism=SCRAM-SHA-256``.
"""

from __future__ import annotations

import os
import uuid

import pytest

pytest.importorskip("pymongo")
URI = os.environ.get("STRANDLY_TEST_MONGO_URI")
pytestmark = pytest.mark.skipif(not URI, reason="STRANDLY_TEST_MONGO_URI is not set")


@pytest.fixture
def env():
    database = "t" + uuid.uuid4().hex[:10]
    yield {"STRANDLY_PLATFORM": "local", "STRANDLY_TABLE_BACKEND": "mongo",
           "STRANDLY_MONGO_URI": URI or "", "STRANDLY_MONGO_DATABASE": database}
    from pymongo import MongoClient

    MongoClient(URI).drop_database(database)


def test_table_roundtrip_conditions_and_queries(env):
    from botocore.exceptions import ClientError

    from strandly.platform.tables import open_table

    t = open_table("runs", key="run_ledger", env=env)
    t.put_item(Item={"task_id": "a", "status": "ok", "tags": {"x"}, "raw": b"\x01"})
    assert t.get_item(Key={"task_id": "a"})["Item"]["tags"] == {"x"}
    with pytest.raises(ClientError):
        t.put_item(Item={"task_id": "a"}, ConditionExpression="attribute_not_exists(task_id)")
    t.update_item(Key={"task_id": "a"}, UpdateExpression="SET #s = :s", ExpressionAttributeNames={"#s": "status"},
                  ExpressionAttributeValues={":s": "failed"})
    assert [i["status"] for i in t.scan()["Items"]] == ["failed"]
    t.delete_item(Key={"task_id": "a"})
    assert t.scan()["Items"] == []


def test_job_store_contract_on_a_real_server(env):
    from test_jobstore_mongo import make_job, make_rev

    from strandly.ops.schedules.model import STATUS_ACTIVE, STATUS_PAUSED
    from strandly.ops.schedules.store import ConflictError
    from strandly.platform.jobstore_mongo import open_job_store

    store = open_job_store("schedules", env=env)
    job = make_job()
    store.create(job, make_rev(job), activation=store.activation_seq())
    with pytest.raises(ConflictError):
        store.create(job, make_rev(job))
    store.update(job.with_changes(version=2, status=STATUS_PAUSED), make_rev(job, 2, "update"),
                 expected_version=1, expected_status=STATUS_ACTIVE)
    assert [r.rev for r in store.revisions("daily")] == [2, 1]
    assert [j.id for j in store.list_jobs()] == ["daily"] and store.activation_seq() == 1
    store.delete("daily", make_rev(job, 3, "delete"), expected_version=2)
    assert store.get("daily") is None
