"""Table behaviour shared by every non-AWS backend: SQLite, Cosmos and Mongo (against in-memory fakes)."""

from __future__ import annotations

from decimal import Decimal

import pytest
from boto3.dynamodb.conditions import Attr, Key
from fake_cosmos import FakeContainer
from fake_mongo import FakeCollection

from strandly.platform.tables import (
    DocumentTable,
    Index,
    TableSpec,
    _CosmosStore,
    _MongoStore,
    _SqliteStore,
)

D = Decimal
SPEC = TableSpec("task_id", indexes=(Index("recent", "gsi_pk", "started_at"),))
COMPOSITE = TableSpec("id", "sk")


@pytest.fixture(params=["sqlite", "cosmos", "mongo"])
def make(request, tmp_path):
    """``make(name, spec)`` -> a table on the parametrised backend."""
    containers: dict[str, FakeContainer] = {}  # one container per table, as in Cosmos
    collections: dict[str, FakeCollection] = {}

    def build(spec: TableSpec = SPEC, name: str = "t") -> DocumentTable:
        if request.param == "sqlite":
            return DocumentTable(name, spec, _SqliteStore(str(tmp_path / "t.db"), name))
        if request.param == "mongo":
            return DocumentTable(name, spec, _MongoStore(collections.setdefault(name, FakeCollection())))
        return DocumentTable(name, spec, _CosmosStore(containers.setdefault(name, FakeContainer())))

    build.backend = request.param
    return build


@pytest.fixture
def table(make):
    return make()


def ledger_row(i: int, status="succeeded", session="s1", **extra):
    return {"task_id": f"t{i}", "gsi_pk": "RUN", "started_at": f"2026-01-01T00:00:{i:02d}",
            "status": status, "session_id": session, **extra}


def test_put_get_roundtrip_numbers_become_decimal(table):
    table.put_item(Item={"task_id": "a", "n": 3, "f": 1.25, "b": True, "none": None,
                         "nest": {"l": [1, "x"]}, "tags": {"p", "q"}, "raw": b"\x00\x01"})
    got = table.get_item(Key={"task_id": "a"})["Item"]
    assert got == {"task_id": "a", "n": D(3), "f": D("1.25"), "b": True, "none": None,
                   "nest": {"l": [D(1), "x"]}, "tags": {"p", "q"}, "raw": b"\x00\x01"}
    assert isinstance(got["n"], Decimal)


def test_get_missing_has_no_item_key(table):
    assert "Item" not in table.get_item(Key={"task_id": "nope"})


def test_get_item_projection(table):
    table.put_item(Item={"task_id": "a", "title": "T", "other": 1})
    got = table.get_item(Key={"task_id": "a"}, ProjectionExpression="#t",
                         ExpressionAttributeNames={"#t": "title"})
    assert got["Item"] == {"title": "T"}


def test_put_replaces_whole_item(table):
    table.put_item(Item={"task_id": "a", "x": 1, "y": 2})
    table.put_item(Item={"task_id": "a", "x": 3})
    assert table.get_item(Key={"task_id": "a"})["Item"] == {"task_id": "a", "x": 3}


def test_bad_keys_rejected(table):
    with pytest.raises(ValueError):
        table.put_item(Item={"x": 1})
    with pytest.raises(ValueError):
        table.put_item(Item={"task_id": ""})
    with pytest.raises(ValueError):
        table.get_item(Key={"task_id": "a", "extra": "b"})


def test_conditional_put_attribute_not_exists(table):
    kw = {"ConditionExpression": "attribute_not_exists(task_id)"}
    table.put_item(Item={"task_id": "a", "v": 1}, **kw)
    with pytest.raises(Exception) as err:
        table.put_item(Item={"task_id": "a", "v": 2}, **kw)
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert table.get_item(Key={"task_id": "a"})["Item"]["v"] == 1


def test_conditional_put_only_if_running(table):
    cond = {"ConditionExpression": "#status = :running",
            "ExpressionAttributeNames": {"#status": "status"},
            "ExpressionAttributeValues": {":running": "running"}}
    # absent row: condition fails
    with pytest.raises(Exception) as err:
        table.put_item(Item=ledger_row(1, "failed"), **cond)
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    table.put_item(Item=ledger_row(1, "running"))
    table.put_item(Item=ledger_row(1, "succeeded"), **cond)
    assert table.get_item(Key={"task_id": "t1"})["Item"]["status"] == "succeeded"
    with pytest.raises(Exception) as err:
        table.put_item(Item=ledger_row(1, "failed"), **cond)
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    assert table.get_item(Key={"task_id": "t1"})["Item"]["status"] == "succeeded"


def test_conditional_put_session_title_guard(table):
    cond = {"ConditionExpression": "attribute_not_exists(#title) OR NOT begins_with(#by, :person)",
            "ExpressionAttributeNames": {"#title": "title", "#by": "updated_by"},
            "ExpressionAttributeValues": {":person": "person"}}
    table.put_item(Item={"task_id": "x", "title": "a", "updated_by": "agent"}, **cond)
    table.put_item(Item={"task_id": "x", "title": "b", "updated_by": "person:1"}, **cond)
    with pytest.raises(Exception) as err:
        table.put_item(Item={"task_id": "x", "title": "c", "updated_by": "agent"}, **cond)
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"


def test_put_return_values_all_old(table):
    assert table.put_item(Item={"task_id": "a", "v": 1}, ReturnValues="ALL_OLD").get("Attributes") is None
    out = table.put_item(Item={"task_id": "a", "v": 2}, ReturnValues="ALL_OLD")
    assert out["Attributes"]["v"] == 1


def test_update_item_set_remove_and_upsert(table):
    out = table.update_item(Key={"task_id": "u"}, UpdateExpression="SET a = :a, #s = :s",
                            ExpressionAttributeNames={"#s": "status"},
                            ExpressionAttributeValues={":a": 1, ":s": "running"}, ReturnValues="ALL_NEW")
    assert out["Attributes"] == {"task_id": "u", "a": 1, "status": "running"}
    table.update_item(Key={"task_id": "u"}, UpdateExpression="SET c = if_not_exists(c, :z), a = a + :n "
                      "REMOVE #s", ExpressionAttributeNames={"#s": "status"},
                      ExpressionAttributeValues={":z": 0, ":n": 4})
    assert table.get_item(Key={"task_id": "u"})["Item"] == {"task_id": "u", "a": 5, "c": 0}


def test_update_item_conditional_reap(table):
    table.put_item(Item=ledger_row(1, "running"))
    kw = {"Key": {"task_id": "t1"},
          "UpdateExpression": "SET #s = :failed, ended_at = :now, reaped = :true",
          "ConditionExpression": "#s = :running", "ExpressionAttributeNames": {"#s": "status"},
          "ExpressionAttributeValues": {":failed": "failed", ":now": "n", ":true": True, ":running": "running"}}
    table.update_item(**kw)
    with pytest.raises(Exception) as err:
        table.update_item(**kw)
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    got = table.get_item(Key={"task_id": "t1"})["Item"]
    assert got["status"] == "failed" and got["reaped"] is True


def test_update_item_cannot_change_key(table):
    table.put_item(Item={"task_id": "a"})
    with pytest.raises(ValueError):
        table.update_item(Key={"task_id": "a"}, UpdateExpression="SET task_id = :v",
                          ExpressionAttributeValues={":v": "b"})


def test_update_return_values_variants(table):
    table.put_item(Item={"task_id": "a", "n": 1, "z": 9})
    kw = {"Key": {"task_id": "a"}, "UpdateExpression": "SET n = n + :one",
          "ExpressionAttributeValues": {":one": 1}}
    assert table.update_item(**kw, ReturnValues="UPDATED_NEW")["Attributes"] == {"n": 2}
    assert table.update_item(**kw, ReturnValues="ALL_OLD")["Attributes"]["n"] == 2
    with pytest.raises(NotImplementedError):
        table.update_item(**kw, ReturnValues="WAT")


def test_delete_item_and_condition(table):
    table.put_item(Item={"task_id": "a", "v": 1})
    with pytest.raises(Exception) as err:
        table.delete_item(Key={"task_id": "a"}, ConditionExpression=Attr("v").eq(2))
    assert err.value.response["Error"]["Code"] == "ConditionalCheckFailedException"
    out = table.delete_item(Key={"task_id": "a"}, ConditionExpression=Attr("v").eq(1), ReturnValues="ALL_OLD")
    assert out["Attributes"]["v"] == 1
    assert "Item" not in table.get_item(Key={"task_id": "a"})
    table.delete_item(Key={"task_id": "a"})  # absent: no error


def test_unsupported_arguments_raise(table):
    with pytest.raises(NotImplementedError):
        table.put_item(Item={"task_id": "a"}, Expected={})
    with pytest.raises(NotImplementedError):
        table.update_item(Key={"task_id": "a"}, AttributeUpdates={})
    with pytest.raises(NotImplementedError):
        table.query(KeyConditionExpression=Key("task_id").eq("a"), Select="SPECIFIC_ATTRIBUTES")
    table.get_item(Key={"task_id": "a"}, ConsistentRead=True)  # harmless flags are accepted


def test_recent_gsi_newest_first_with_limit(table):
    for i in range(1, 8):
        table.put_item(Item=ledger_row(i))
    table.put_item(Item={"task_id": "title", "session_id": "s", "title": "x"})  # no gsi_pk: not indexed
    table.put_item(Item={**ledger_row(9), "gsi_pk": "OTHER"})
    resp = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"),
                       ScanIndexForward=False, Limit=3)
    assert [i["task_id"] for i in resp["Items"]] == ["t7", "t6", "t5"]
    assert resp["Count"] == 3 and resp["ScannedCount"] == 3
    assert resp["LastEvaluatedKey"] == {"task_id": "t5", "gsi_pk": "RUN", "started_at": "2026-01-01T00:00:05"}
    oldest = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"), Limit=2)
    assert [i["task_id"] for i in oldest["Items"]] == ["t1", "t2"]


@pytest.mark.parametrize("forward", [True, False])
def test_query_pagination_visits_everything_once(table, forward):
    for i in range(1, 11):
        table.put_item(Item=ledger_row(i))
    seen, kw, pages = [], {}, 0
    while True:
        resp = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"),
                           ScanIndexForward=forward, Limit=3, **kw)
        seen += [i["task_id"] for i in resp["Items"]]
        pages += 1
        if "LastEvaluatedKey" not in resp:
            break
        kw = {"ExclusiveStartKey": resp["LastEvaluatedKey"]}
    expected = [f"t{i}" for i in range(1, 11)]
    assert seen == (expected if forward else expected[::-1])
    assert pages == 4


def test_pagination_survives_a_deleted_cursor_row(table):
    for i in range(1, 6):
        table.put_item(Item=ledger_row(i))
    first = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"), Limit=2)
    table.delete_item(Key={"task_id": "t2"})
    rest = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"),
                       ExclusiveStartKey=first["LastEvaluatedKey"])
    assert [i["task_id"] for i in rest["Items"]] == ["t3", "t4", "t5"]


def test_query_filter_applies_after_limit_and_counts_scanned(table):
    for i in range(1, 7):
        table.put_item(Item=ledger_row(i, status="running" if i % 3 == 0 else "ok",
                                       session="sched-a" if i % 2 else "other"))
    resp = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"),
                       FilterExpression=Attr("session_id").begins_with("sched-"), ScanIndexForward=False,
                       Limit=4)
    assert resp["ScannedCount"] == 4
    assert [i["task_id"] for i in resp["Items"]] == ["t5", "t3"]
    assert resp["Count"] == 2 and "LastEvaluatedKey" in resp
    running = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN"),
                          FilterExpression=Attr("status").eq("running"))
    assert [i["task_id"] for i in running["Items"]] == ["t3", "t6"]
    assert "LastEvaluatedKey" not in running


def test_query_range_condition_on_index(table):
    for i in range(1, 6):
        table.put_item(Item=ledger_row(i))
    resp = table.query(IndexName="recent", ScanIndexForward=False,
                       KeyConditionExpression=Key("gsi_pk").eq("RUN") & Key("started_at").gte("2026-01-01T00:00:03"))
    assert [i["task_id"] for i in resp["Items"]] == ["t5", "t4", "t3"]
    resp = table.query(IndexName="recent", KeyConditionExpression=Key("gsi_pk").eq("RUN")
                       & Key("started_at").between("2026-01-01T00:00:02", "2026-01-01T00:00:03"))
    assert [i["task_id"] for i in resp["Items"]] == ["t2", "t3"]


def test_query_string_expression_and_count_and_projection(table):
    for i in range(1, 4):
        table.put_item(Item=ledger_row(i))
    kw = {"IndexName": "recent", "KeyConditionExpression": "gsi_pk = :p", "ExpressionAttributeValues": {":p": "RUN"}}
    assert table.query(**kw, Select="COUNT") == {**table.query(**kw, Select="COUNT")} | {"Count": 3}
    assert "Items" not in table.query(**kw, Select="COUNT")
    resp = table.query(**kw, ProjectionExpression="task_id")
    assert resp["Items"] == [{"task_id": "t1"}, {"task_id": "t2"}, {"task_id": "t3"}]


def test_query_requires_hash_equality(table):
    with pytest.raises(ValueError):
        table.query(IndexName="recent", KeyConditionExpression=Key("started_at").gte("a"))
    with pytest.raises(ValueError):
        table.query(IndexName="nope", KeyConditionExpression=Key("gsi_pk").eq("RUN"))


def test_base_table_query_composite_key(make):
    t = make(COMPOSITE, "sched")
    for sk in ("job", "rev#0001", "rev#0002", "rev#0003"):
        t.put_item(Item={"id": "j1", "sk": sk})
    t.put_item(Item={"id": "j2", "sk": "job"})
    resp = t.query(KeyConditionExpression="#id = :id AND begins_with(#sk, :rev)",
                   ExpressionAttributeNames={"#id": "id", "#sk": "sk"},
                   ExpressionAttributeValues={":id": "j1", ":rev": "rev#"}, ScanIndexForward=False, Limit=2)
    assert [i["sk"] for i in resp["Items"]] == ["rev#0003", "rev#0002"]
    page2 = t.query(KeyConditionExpression=Key("id").eq("j1"), ExclusiveStartKey=resp["LastEvaluatedKey"],
                    ScanIndexForward=False)
    assert [i["sk"] for i in page2["Items"]] == ["rev#0001", "job"]
    assert t.get_item(Key={"id": "j2", "sk": "job"})["Item"] == {"id": "j2", "sk": "job"}
    with pytest.raises(ValueError):
        t.get_item(Key={"id": "j2"})


def test_work_product_style_status_gsi(make):
    spec = TableSpec("work_product_id", indexes=(Index("by_status", "status", "updated_at"),
                                                 Index("by_session", "session_id", "created_at")))
    t = make(spec, "wp")
    for i, (status, sess) in enumerate([("draft", "gh-1"), ("posted", "gh-1"), ("draft", "gh-2")]):
        t.put_item(Item={"work_product_id": f"w{i}", "status": status, "session_id": sess,
                         "updated_at": f"2026-02-0{i + 1}", "created_at": f"2026-01-0{i + 1}"})
    drafts = t.query(IndexName="by_status", KeyConditionExpression=Key("status").eq("draft"), ScanIndexForward=False)
    assert [i["work_product_id"] for i in drafts["Items"]] == ["w2", "w0"]
    hist = t.query(IndexName="by_session", KeyConditionExpression=Key("session_id").eq("gh-1"), ScanIndexForward=False)
    assert [i["work_product_id"] for i in hist["Items"]] == ["w1", "w0"]


def test_gsi_without_range_key(make):
    spec = TableSpec("person_id", indexes=(Index("by_github", "github_login"),))
    t = make(spec, "people")
    t.put_item(Item={"person_id": "p1", "github_login": "ann"})
    t.put_item(Item={"person_id": "p2"})  # sparse
    resp = t.query(IndexName="by_github", KeyConditionExpression=Key("github_login").eq("ann"))
    assert [i["person_id"] for i in resp["Items"]] == ["p1"]


def test_numeric_sort_and_keys(make):
    spec = TableSpec("k", "n")
    t = make(spec, "nums")
    for n in (10, 2, 33, 1):
        t.put_item(Item={"k": "a", "n": n})
    resp = t.query(KeyConditionExpression=Key("k").eq("a"))
    assert [i["n"] for i in resp["Items"]] == [1, 2, 10, 33]
    assert t.get_item(Key={"k": "a", "n": 10})["Item"]["n"] == 10


def test_scan_filter_pagination(table):
    for i in range(1, 8):
        table.put_item(Item={"task_id": f"t{i}", "n": i})
    seen, kw = [], {}
    while True:
        resp = table.scan(FilterExpression=Attr("n").gt(2), Limit=3, **kw)
        seen += [i["n"] for i in resp["Items"]]
        if "LastEvaluatedKey" not in resp:
            break
        kw = {"ExclusiveStartKey": resp["LastEvaluatedKey"]}
    assert seen == [3, 4, 5, 6, 7]
    assert table.scan(FilterExpression="#n IN (:a, :b)", ExpressionAttributeNames={"#n": "n"},
                      ExpressionAttributeValues={":a": 1, ":b": 7})["Count"] == 2


def test_tables_are_isolated_by_name(make):
    a, b = make(SPEC, "one"), make(SPEC, "two")
    a.put_item(Item={"task_id": "x", "v": 1})
    assert "Item" not in b.get_item(Key={"task_id": "x"})
    assert b.scan()["Items"] == []


def test_big_and_odd_numbers_roundtrip(table):
    table.put_item(Item={"task_id": "n", "big": 10**30, "frac": D("0.1234567890123456789012"), "neg": -7})
    got = table.get_item(Key={"task_id": "n"})["Item"]
    assert got["big"] == 10**30 and got["frac"] == D("0.1234567890123456789012") and got["neg"] == -7


def test_concurrent_increments_are_atomic(make):
    import threading

    t = make()
    t.put_item(Item={"task_id": "c", "n": 0})

    def bump():
        for _ in range(10):
            t.update_item(Key={"task_id": "c"}, UpdateExpression="ADD n :one",
                          ExpressionAttributeValues={":one": 1})

    threads = [threading.Thread(target=bump) for _ in range(4)]
    [th.start() for th in threads]
    [th.join() for th in threads]
    assert t.get_item(Key={"task_id": "c"})["Item"]["n"] == 40
