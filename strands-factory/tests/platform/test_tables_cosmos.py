"""Cosmos-specific adapter behaviour, against an in-memory fake container (no SDK, no network)."""

from __future__ import annotations

import time
from decimal import Decimal

import pytest
from boto3.dynamodb.conditions import Key
from fake_cosmos import FakeContainer, FakeCosmosError

from strandly.platform import tables
from strandly.platform.tables import DocumentTable, TableSpec, _CosmosStore, open_table

SPEC = TableSpec("task_id")


def make(spec=SPEC):
    container = FakeContainer()
    return DocumentTable("t", spec, _CosmosStore(container)), container


def test_document_shape_and_partition_key():
    t, c = make(TableSpec("id", "sk"))
    t.put_item(Item={"id": "job/1?x#y", "sk": "rev#1", "_etag": "user-attr", "ttl": 1})
    ((pk, doc_id), doc), = c.docs.items()
    assert pk == "job/1?x#y" and doc["pk"] == pk
    assert not any(ch in doc_id for ch in "/\\?#")  # characters Cosmos forbids in an id
    assert doc["item"]["_etag"] == "user-attr"  # item attributes cannot collide with system fields
    assert t.get_item(Key={"id": "job/1?x#y", "sk": "rev#1"})["Item"]["_etag"] == "user-attr"


def test_unconditional_put_is_a_single_upsert():
    t, c = make()
    t.put_item(Item={"task_id": "a"})
    assert c.calls == ["upsert"]


def test_ttl_epoch_becomes_cosmos_seconds():
    t, c = make()
    t.put_item(Item={"task_id": "a", "ttl": int(time.time()) + 3600})
    (doc,) = c.docs.values()
    assert 3500 < doc["ttl"] <= 3600


def test_conditional_create_uses_create_item_and_maps_409():
    t, c = make()
    kw = {"ConditionExpression": "attribute_not_exists(task_id)"}
    t.put_item(Item={"task_id": "a"}, **kw)
    assert c.calls == ["read", "create"]
    with pytest.raises(Exception) as err:
        t.put_item(Item={"task_id": "a"}, **kw)
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_etag_conflict_retries_and_reevaluates_condition():
    t, c = make()
    t.put_item(Item={"task_id": "a", "status": "running"})
    # a racing writer finishes the run between our read and our replace
    c.before_write = lambda: c.upsert_item({"id": next(iter(c.docs))[1], "pk": "a",
                                            "item": {"task_id": "a", "status": "succeeded"}})
    with pytest.raises(Exception) as err:
        t.put_item(Item={"task_id": "a", "status": "failed"}, ConditionExpression="#s = :r",
                   ExpressionAttributeNames={"#s": "status"}, ExpressionAttributeValues={":r": "running"})
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert c.calls.count("replace") == 1  # first attempt hit 412, the retry failed its condition
    assert t.get_item(Key={"task_id": "a"})["Item"]["status"] == "succeeded"


def test_update_retries_on_412_and_applies_to_fresh_state():
    t, c = make()
    t.put_item(Item={"task_id": "a", "n": 1})
    doc_id = next(iter(c.docs))[1]
    c.before_write = lambda: c.upsert_item({"id": doc_id, "pk": "a", "item": {"task_id": "a", "n": 10}})
    t.update_item(Key={"task_id": "a"}, UpdateExpression="ADD n :one", ExpressionAttributeValues={":one": 1})
    assert t.get_item(Key={"task_id": "a"})["Item"]["n"] == 11


def test_create_race_on_new_item_retries():
    t, c = make()
    c.before_write = lambda: c.upsert_item({"id": "a|", "pk": "a", "item": {"task_id": "a", "v": 1}})
    t.update_item(Key={"task_id": "a"}, UpdateExpression="ADD v :one", ExpressionAttributeValues={":one": 1})
    assert t.get_item(Key={"task_id": "a"})["Item"]["v"] == 2


def test_persistent_conflicts_give_up():
    t, c = make()
    t.put_item(Item={"task_id": "a", "n": 1})
    doc_id = next(iter(c.docs))[1]

    orig = c.replace_item

    def losing(*a, **k):
        c.upsert_item({"id": doc_id, "pk": "a", "item": {"task_id": "a", "n": 1}})
        return orig(*a, **k)

    c.replace_item = losing
    with pytest.raises(RuntimeError, match="contention"):
        t.update_item(Key={"task_id": "a"}, UpdateExpression="ADD n :one", ExpressionAttributeValues={":one": 1})


def test_other_errors_propagate():
    t, c = make()

    def boom(*a, **k):
        raise FakeCosmosError(429)

    c.read_item = boom
    with pytest.raises(FakeCosmosError):
        t.get_item(Key={"task_id": "a"})


def test_delete_with_etag_and_missing():
    t, c = make()
    t.delete_item(Key={"task_id": "ghost"})  # 404 swallowed
    t.put_item(Item={"task_id": "a", "v": 1})
    t.delete_item(Key={"task_id": "a"}, ConditionExpression="v = :v", ExpressionAttributeValues={":v": 1})
    assert not c.docs


def test_queries_are_partition_scoped_for_base_table_and_cross_partition_for_gsi():
    from strandly.platform.tables import Index

    spec = TableSpec("task_id", indexes=(Index("recent", "gsi_pk", "started_at"),))
    t, c = make(spec)
    t.put_item(Item={"task_id": "a", "gsi_pk": "RUN", "started_at": "1"})
    t.query(KeyConditionExpression=Key("task_id").eq("a"))
    t.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"))
    assert c.calls[-2:] == ["query", "query"]


def test_decimal_hash_value_in_gsi_query():
    from strandly.platform.tables import Index

    t, _ = make(TableSpec("id", indexes=(Index("by_n", "n"),)))
    t.put_item(Item={"id": "a", "n": 7})
    t.put_item(Item={"id": "b", "n": 8})
    got = t.query(IndexName="by_n", KeyConditionExpression=Key("n").eq(Decimal(7)))
    assert [i["id"] for i in got["Items"]] == ["a"]


class _FakeDatabase:
    def __init__(self):
        self.containers: dict[str, FakeContainer] = {}
        self.created: list[dict] = []

    def get_container_client(self, name):
        return self.containers.setdefault(name, FakeContainer())

    def create_container_if_not_exists(self, **kw):
        self.created.append(kw)
        return self.get_container_client(kw["id"])


def test_open_table_on_azure_uses_cosmos_container(monkeypatch):
    seen = {}
    db = _FakeDatabase()
    monkeypatch.setattr(tables, "_cosmos_container", lambda name, env: seen.update(name=name, env=dict(env)) or db.get_container_client(name))
    env = {"STRANDLY_PLATFORM": "azure", "STRANDLY_COSMOS_ENDPOINT": "https://x.documents.azure.com"}
    t = open_table("strandly-runs", key="run_ledger", env=env)
    t.put_item(Item={"task_id": "a"})
    assert seen["name"] == "strandly-runs" and t.get_item(Key={"task_id": "a"})["Item"] == {"task_id": "a"}


def test_missing_endpoint_and_missing_sdk_messages(monkeypatch):
    with pytest.raises(RuntimeError, match="STRANDLY_COSMOS_ENDPOINT"):
        open_table("t", key="run_ledger", env={"STRANDLY_PLATFORM": "azure"})
    import builtins

    real = builtins.__import__

    def no_azure(name, *a, **k):
        if name.startswith("azure"):
            raise ImportError(name)
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", no_azure)
    with pytest.raises(RuntimeError, match="azure"):
        open_table("t", key="run_ledger", env={"STRANDLY_PLATFORM": "azure", "STRANDLY_COSMOS_ENDPOINT": "https://e"})
