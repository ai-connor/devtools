"""The DynamoDB expression subset (strandly.platform.dynexpr)."""

from __future__ import annotations

from decimal import Decimal

import pytest
from boto3.dynamodb.conditions import Attr, Key

from strandly.platform.dynexpr import (
    MISSING,
    Condition,
    ConditionalCheckFailedException,
    apply_update,
    evaluate,
    normalize,
    project,
)

D = Decimal
ITEM = {"a": D(5), "s": "hello", "flag": True, "m": {"x": D(1), "y": ["p", "q"]}, "tags": {"a", "b"},
        "l": [D(1), D(2)], "status": "running"}


def ev(expr, names=None, values=None, item=ITEM):
    return evaluate(expr, item, names, values)


@pytest.mark.parametrize("expr,values,expected", [
    ("a = :v", {":v": 5}, True),
    ("a = :v", {":v": 6}, False),
    ("a <> :v", {":v": 6}, True),
    ("a < :v", {":v": 6}, True),
    ("a <= :v", {":v": 5}, True),
    ("a > :v", {":v": 5}, False),
    ("a >= :v", {":v": 5}, True),
    ("s = :v", {":v": "hello"}, True),
    ("s < :v", {":v": "help"}, True),
    ("a = :v", {":v": "5"}, False),  # type mismatch never equal
    ("a <> :v", {":v": "5"}, True),
    ("a < :v", {":v": "9"}, False),  # nor ordered
    ("flag = :t", {":t": True}, True),
    ("a = :t", {":t": True}, False),  # bool is not a number
    ("missing = :v", {":v": 1}, False),
    ("missing <> :v", {":v": 1}, True),
    ("missing < :v", {":v": 1}, False),
    ("a BETWEEN :lo AND :hi", {":lo": 1, ":hi": 5}, True),
    ("a BETWEEN :lo AND :hi", {":lo": 6, ":hi": 9}, False),
    ("a IN (:x, :y)", {":x": 1, ":y": 5}, True),
    ("a IN (:x, :y)", {":x": 1, ":y": 2}, False),
    ("attribute_exists(a)", {}, True),
    ("attribute_exists(missing)", {}, False),
    ("attribute_not_exists(missing)", {}, True),
    ("attribute_not_exists(a)", {}, False),
    ("begins_with(s, :p)", {":p": "he"}, True),
    ("begins_with(s, :p)", {":p": "lo"}, False),
    ("begins_with(a, :p)", {":p": "5"}, False),
    ("contains(s, :p)", {":p": "ell"}, True),
    ("contains(tags, :p)", {":p": "a"}, True),
    ("contains(tags, :p)", {":p": "z"}, False),
    ("contains(l, :p)", {":p": 2}, True),
    ("size(s) = :n", {":n": 5}, True),
    ("size(l) > :n", {":n": 1}, True),
    ("m.x = :v", {":v": 1}, True),
    ("m.y[1] = :v", {":v": "q"}, True),
    ("m.y[7] = :v", {":v": "q"}, False),
    ("a = :v AND s = :w", {":v": 5, ":w": "hello"}, True),
    ("a = :v AND s = :w", {":v": 5, ":w": "nope"}, False),
    ("a = :v OR s = :w", {":v": 0, ":w": "hello"}, True),
    ("NOT a = :v", {":v": 0}, True),
    ("NOT (a = :v OR s = :w)", {":v": 5, ":w": "x"}, False),
    ("a = :v OR s = :w AND flag = :f", {":v": 5, ":w": "x", ":f": False}, True),  # AND binds tighter
    ("(a = :v OR s = :w) AND flag = :f", {":v": 5, ":w": "x", ":f": False}, False),
    ("attribute_not_exists(thread) OR last < :ts", {":ts": 3}, True),
    ("and_ = :v", {":v": 1}, False),
])
def test_condition_strings(expr, values, expected):
    assert ev(expr, values=values) is expected


def test_name_placeholders_including_nested():
    assert ev("#s = :r", {"#s": "status"}, {":r": "running"})
    assert ev("#m.#x = :v", {"#m": "m", "#x": "x"}, {":v": 1})
    assert not ev("#s = :r", {"#s": "status"}, {":r": "failed"})


def test_missing_placeholder_is_an_error():
    with pytest.raises(ValueError, match="#nope"):
        ev("#nope = :v", values={":v": 1})
    with pytest.raises(ValueError, match=":nope"):
        ev("a = :nope")


def test_absent_item_for_conditional_put():
    assert evaluate("attribute_not_exists(task_id)", None)
    assert not evaluate("attribute_exists(task_id)", None)
    assert not evaluate("#s = :r", None, {"#s": "status"}, {":r": "running"})


@pytest.mark.parametrize("expr", [
    "attribute_type(a, :t)", "a = :v +", "a ==", "a IN :v", "foo(a)", "a = $x", "a = :v;",
])
def test_unsupported_or_bad_syntax_raises(expr):
    with pytest.raises((NotImplementedError, ValueError)):
        ev(expr, values={":v": 1, ":t": "N"})


def test_unsupported_function_is_not_implemented():
    with pytest.raises(NotImplementedError):
        ev("attribute_type(a, :t)", values={":t": "N"})
    with pytest.raises(NotImplementedError):
        ev("a = :v $", values={":v": 1})


def test_boto3_condition_objects():
    assert evaluate(Attr("a").eq(5), ITEM)
    assert evaluate(Attr("a").gt(4) & Attr("s").begins_with("he"), ITEM)
    assert evaluate(Attr("a").lt(1) | Attr("flag").eq(True), ITEM)
    assert evaluate(~Attr("a").eq(1), ITEM)
    assert evaluate(Attr("a").between(1, 9), ITEM)
    assert evaluate(Attr("a").is_in([5, 6]), ITEM)
    assert evaluate(Attr("a").ne(6), ITEM)
    assert evaluate(Attr("m.x").eq(1), ITEM)
    assert evaluate(Attr("m.y[0]").eq("p"), ITEM)
    assert evaluate(Attr("missing").not_exists(), ITEM)
    assert evaluate(Attr("a").exists(), ITEM)
    assert evaluate(Attr("tags").contains("a"), ITEM)
    assert evaluate(Attr("s").size().eq(5), ITEM)
    assert evaluate(Key("a").gte(5), ITEM)
    assert not evaluate(Key("a").gt(5), ITEM)


def test_key_condition_equality_extraction():
    c = Condition.parse(Key("gsi_pk").eq("RUN") & Key("started_at").gte("2026"))
    assert c.equality("gsi_pk") == "RUN"
    assert c.equality("started_at") is MISSING  # not an equality
    c = Condition.parse("#k = :v AND begins_with(#sk, :p)", {"#k": "id", "#sk": "sk"}, {":v": "j1", ":p": "rev#"})
    assert c.equality("id") == "j1"
    assert c.matches({"id": "j1", "sk": "rev#2"})
    assert not c.matches({"id": "j1", "sk": "job"})
    assert Condition.parse("a = :v OR b = :v", None, {":v": 1}).equality("a") is MISSING


def test_conditional_check_failed_shape():
    e = ConditionalCheckFailedException("PutItem")
    assert e.response["Error"]["Code"] == "ConditionalCheckFailedException"
    from botocore.exceptions import ClientError

    assert isinstance(e, ClientError)


# ---- updates ----


def upd(expr, item=None, names=None, values=None):
    return apply_update(expr, item if item is not None else ITEM, names, values)


def test_set_simple_and_nested():
    new, touched = upd("SET b = :v, m.x = :n, #s = :st", names={"#s": "status"},
                       values={":v": "x", ":n": 9, ":st": "failed"})
    assert new["b"] == "x" and new["m"]["x"] == D(9) and new["status"] == "failed"
    assert touched == {"b", "m", "status"}
    assert ITEM["status"] == "running"  # input untouched


def test_set_if_not_exists_and_arithmetic():
    new, _ = upd("SET b = if_not_exists(b, :z), a = a + :n, c = a - :n", values={":z": 0, ":n": 2})
    assert new["b"] == 0 and new["a"] == 7 and new["c"] == 3
    new2, _ = upd("SET a = if_not_exists(a, :z)", values={":z": 0})
    assert new2["a"] == 5


def test_set_uses_original_values_for_every_clause():
    new, _ = upd("SET a = :one, b = a + :one", values={":one": 1})
    assert new["a"] == 1 and new["b"] == 6


def test_set_list_append_and_index():
    new, _ = upd("SET l = list_append(l, :x), m.y[0] = :v", values={":x": [3], ":v": "z"})
    assert new["l"] == [1, 2, 3] and new["m"]["y"] == ["z", "q"]


def test_remove_attrs_nested_and_index():
    new, _ = upd("REMOVE s, m.x, l[0], nothing")
    assert "s" not in new and "x" not in new["m"] and new["l"] == [2]


def test_add_numbers_and_sets_delete_sets():
    new, _ = upd("ADD a :n, fresh :n, tags :t", values={":n": 3, ":t": {"c"}})
    assert new["a"] == 8 and new["fresh"] == 3 and new["tags"] == {"a", "b", "c"}
    new, _ = upd("DELETE tags :t", values={":t": {"a"}})
    assert new["tags"] == {"b"}
    new, _ = upd("DELETE tags :t", values={":t": {"a", "b"}})
    assert "tags" not in new


def test_mixed_sections():
    new, _ = upd("SET b = :v REMOVE s ADD a :n", values={":v": 1, ":n": 1})
    assert new["b"] == 1 and "s" not in new and new["a"] == 6


@pytest.mark.parametrize("expr", [
    "SET m.nope.deep = :v", "SET a = s + :v", "ADD s :v", "SET a = :v + ", "FOO a = :v", "",
    "SET a = missing + :v",
])
def test_bad_updates_raise(expr):
    with pytest.raises((ValueError, NotImplementedError)):
        upd(expr, values={":v": 1})


def test_normalize_numbers_and_sets():
    out = normalize({"i": 1, "f": 1.5, "b": True, "n": None, "l": [1, {"x": 2}], "s": {1, 2}})
    assert out["i"] == D(1) and isinstance(out["i"], Decimal) and out["f"] == D("1.5")
    assert out["b"] is True and out["l"][1]["x"] == D(2) and out["s"] == {D(1), D(2)}
    with pytest.raises(ValueError):
        normalize(float("nan"))
    with pytest.raises(TypeError):
        normalize(object())


def test_projection():
    assert project(ITEM, "s, #a, m.x, nope", {"#a": "a"}) == {"s": "hello", "a": 5, "m": {"x": 1}}
    assert project(ITEM, None) == ITEM
