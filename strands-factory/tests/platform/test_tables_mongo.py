"""Mongo-specific adapter behaviour, against an in-memory fake collection (no driver, no network)."""

from __future__ import annotations

import builtins
from datetime import datetime, timezone
from decimal import Decimal

import pytest
from fake_mongo import FakeCollection

from strandly.platform import tables
from strandly.platform.tables import DocumentTable, TableSpec, _MongoStore, open_table

SPEC = TableSpec("id", "sk")


def make():
    c = FakeCollection()
    return DocumentTable("t", SPEC, _MongoStore(c)), c


def test_documents_hold_the_item_under_item_with_a_safe_id():
    t, c = make()
    t.put_item(Item={"id": "a/b", "sk": "x#1", "n": 5})
    (doc,) = c.docs.values()
    assert doc["_id"] == "a%2Fb|x%231" and doc["pk"] == "a/b" and doc["sk"] == "x#1"
    assert doc["item"] == {"id": "a/b", "sk": "x#1", "n": 5} and doc["v"] == 1


def test_every_write_bumps_the_version():
    t, c = make()
    t.put_item(Item={"id": "a", "sk": "s"})
    t.update_item(Key={"id": "a", "sk": "s"}, UpdateExpression="SET n = :n",
                  ExpressionAttributeValues={":n": 1})
    assert c.docs["a|s"]["v"] == 2 and c.docs["a|s"]["item"]["n"] == 1


def test_ttl_epoch_becomes_an_expire_at_date_and_is_removed_with_it():
    t, c = make()
    t.put_item(Item={"id": "a", "sk": "s", "ttl": 2_000_000_000})
    assert c.docs["a|s"]["expireAt"] == datetime.fromtimestamp(2_000_000_000, tz=timezone.utc)
    t.put_item(Item={"id": "a", "sk": "s"})
    assert "expireAt" not in c.docs["a|s"]


def test_a_stale_conditional_update_retries_on_fresh_state():
    t, c = make()
    t.put_item(Item={"id": "a", "sk": "s", "n": 0})

    def racer():
        t.update_item(Key={"id": "a", "sk": "s"}, UpdateExpression="ADD n :one",
                      ExpressionAttributeValues={":one": 1})

    c.before_write = racer
    t.update_item(Key={"id": "a", "sk": "s"}, UpdateExpression="ADD n :one",
                  ExpressionAttributeValues={":one": 1})
    assert t.get_item(Key={"id": "a", "sk": "s"})["Item"]["n"] == Decimal(2)  # neither add was lost


def test_create_if_absent_loses_to_a_racing_create():
    from botocore.exceptions import ClientError

    t, c = make()
    c.before_write = lambda: t.put_item(Item={"id": "a", "sk": "s", "who": "racer"})
    with pytest.raises(ClientError):
        t.put_item(Item={"id": "a", "sk": "s", "who": "me"},
                   ConditionExpression="attribute_not_exists(id)")
    assert t.get_item(Key={"id": "a", "sk": "s"})["Item"]["who"] == "racer"


def test_open_table_with_the_mongo_backend(monkeypatch):
    seen = {}
    coll = FakeCollection()
    monkeypatch.setattr(tables, "_mongo_collection", lambda name, env: seen.update(name=name) or coll)
    for env in ({"STRANDLY_PLATFORM": "local", "STRANDLY_TABLE_BACKEND": "mongo"},
                {"STRANDLY_PLATFORM": "azure", "STRANDLY_TABLE_BACKEND": "mongo"}):
        t = open_table("runs", key="run_ledger", env=env)
        t.put_item(Item={"task_id": "a"})
        assert seen["name"] == "runs" and t.get_item(Key={"task_id": "a"})["Item"] == {"task_id": "a"}


def test_azure_still_defaults_to_cosmos_and_aws_ignores_the_setting():
    assert tables._table_backend("azure", {}) == "cosmos"
    assert tables._table_backend("aws", {"STRANDLY_TABLE_BACKEND": "mongo"}) == "dynamodb"
    assert tables._table_backend("local", {"STRANDLY_TABLE_BACKEND": "mongo"}) == "mongo"


def test_missing_uri_and_missing_driver_messages(monkeypatch):
    with pytest.raises(RuntimeError, match="STRANDLY_MONGO_URI"):
        open_table("t", key="run_ledger", env={"STRANDLY_PLATFORM": "local", "STRANDLY_TABLE_BACKEND": "mongo"})
    real = builtins.__import__

    def no_pymongo(name, *a, **k):
        if name.startswith("pymongo"):
            raise ImportError(name)
        return real(name, *a, **k)

    monkeypatch.setattr(builtins, "__import__", no_pymongo)
    with pytest.raises(RuntimeError, match=r"strands-factory\[mongo\]"):
        open_table("t", key="run_ledger", env={"STRANDLY_PLATFORM": "local", "STRANDLY_TABLE_BACKEND": "mongo",
                                                "STRANDLY_MONGO_URI": "mongodb://x"})
