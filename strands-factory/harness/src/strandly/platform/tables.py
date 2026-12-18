"""``open_table``: a DynamoDB ``Table``-shaped object for whichever platform this process runs on.

Call sites that use boto3's resource-style ``Table`` (``put_item`` / ``get_item`` / ``update_item``
/ ``delete_item`` / ``query`` / ``scan``) open it here instead of calling ``boto3`` directly:

* ``aws`` (default): ``boto3.Session(region_name=region).resource("dynamodb").Table(name)``, exactly
  as before. boto3 honours ``AWS_ENDPOINT_URL_DYNAMODB``, so Docker Compose's DynamoDB Local needs
  no code (``STRANDLY_PLATFORM=local`` with ``STRANDLY_TABLE_BACKEND=dynamodb``, or an endpoint set).
* ``local`` + ``STRANDLY_TABLE_BACKEND=sqlite``: one SQLite file (``STRANDLY_SQLITE_PATH``, default
  ``.strandly/tables.db``) holding every table. For tests and a laptop without Docker.
* ``azure``: Azure Cosmos DB for NoSQL (``STRANDLY_COSMOS_ENDPOINT``, ``STRANDLY_COSMOS_DATABASE``
  default ``strandly``). One container per table with partition key ``/pk``; auth is
  ``STRANDLY_COSMOS_KEY`` when set, else ``azure.identity.DefaultAzureCredential``. Containers must
  exist (``STRANDLY_COSMOS_CREATE_CONTAINERS=1`` creates them, which needs a key).

* ``STRANDLY_TABLE_BACKEND=mongo`` (``local`` or ``azure``): any MongoDB-wire-protocol server, e.g.
  FerretDB on Postgres+DocumentDB locally, Cosmos DB for MongoDB vCore, or Amazon DocumentDB
  (``STRANDLY_MONGO_URI`` required, ``STRANDLY_MONGO_DATABASE`` default ``strandly``). One collection
  per table, documents ``{_id, pk, sk, item, v}``; needs the ``mongo`` extra (``pymongo``). No
  multi-document transactions are used.

The non-AWS tables evaluate the expression subset in :mod:`strandly.platform.dynexpr` and need the
table's key schema, which DynamoDB itself would supply: pass ``key=`` as a role name from
:data:`ROLES` (``"run_ledger"``, ``"work_product"``, ...) or a :class:`TableSpec`.

Importable from ``strandly.ops`` (stdlib + boto3 only): sqlite, azure and boto3 are imported lazily.
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import sqlite3
import threading
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from urllib.parse import quote

from strandly.platform import AWS, AZURE, platform_name
from strandly.platform.dynexpr import (
    MISSING,
    Condition,
    ConditionalCheckFailedException,
    apply_update,
    normalize,
    project,
    sort_key,
)

BACKEND_ENV = "STRANDLY_TABLE_BACKEND"
SQLITE_PATH_ENV = "STRANDLY_SQLITE_PATH"
DEFAULT_SQLITE_PATH = ".strandly/tables.db"
COSMOS_ENDPOINT_ENV = "STRANDLY_COSMOS_ENDPOINT"
COSMOS_DATABASE_ENV = "STRANDLY_COSMOS_DATABASE"
COSMOS_KEY_ENV = "STRANDLY_COSMOS_KEY"
COSMOS_CREATE_ENV = "STRANDLY_COSMOS_CREATE_CONTAINERS"
DEFAULT_COSMOS_DATABASE = "strandly"
MONGO_URI_ENV = "STRANDLY_MONGO_URI"
MONGO_DATABASE_ENV = "STRANDLY_MONGO_DATABASE"
DEFAULT_MONGO_DATABASE = "strandly"
PARTITION_PATH = "/pk"


# ---- key schemas -------------------------------------------------------------------------


@dataclass(frozen=True)
class Index:
    name: str
    hash: str
    range: str | None = None


@dataclass(frozen=True)
class TableSpec:
    """A table's key schema (mirrors ``infra/stacks/data_stack.py``)."""

    hash: str
    range: str | None = None
    indexes: tuple[Index, ...] = ()

    def index(self, name: str) -> Index:
        for ix in self.indexes:
            if ix.name == name:
                return ix
        raise ValueError(f"no index {name!r}; known: {[i.name for i in self.indexes]}")


ROLES: dict[str, TableSpec] = {
    "run_ledger": TableSpec("task_id", indexes=(Index("recent", "gsi_pk", "started_at"),)),
    "dedup": TableSpec("thread_id"),
    "mention_log": TableSpec("mention_id", indexes=(Index("recent", "gsi_pk", "seen_at"),)),
    "people": TableSpec("person_id", indexes=(
        Index("by_github", "github_login"), Index("by_slack", "slack_user_id"),
        Index("by_cognito", "cognito_sub"),
    )),
    "work_product": TableSpec("work_product_id", indexes=(
        Index("by_status", "status", "updated_at"), Index("by_session", "session_id", "created_at"),
    )),
    "schedules": TableSpec("id", "sk"),
}


def resolve_spec(key: str | TableSpec | None, name: str = "", config: Any = None) -> TableSpec:
    if isinstance(key, TableSpec):
        return key
    if isinstance(key, str):
        try:
            return ROLES[key]
        except KeyError:
            raise ValueError(f"unknown table role {key!r}; known: {sorted(ROLES)}") from None
    configured = {
        "run_ledger": "run_ledger_table", "work_product": "work_product_table",
        "dedup": "dedup_table", "mention_log": "mention_log_table", "people": "people_table",
    }
    for role, attr in configured.items():
        if config is not None and name and getattr(config, attr, None) == name:
            return ROLES[role]
    raise ValueError(f"table {name!r}: pass key=<role or TableSpec> (roles: {sorted(ROLES)})")


# ---- JSON codec (items <-> storable documents) -------------------------------------------

_EXACT = 2**53


def encode(value: Any) -> Any:
    """Item value -> JSON-able. Numbers stay JSON numbers when exact; sets and bytes are tagged."""
    if isinstance(value, Decimal):
        if value == value.to_integral_value() and abs(value) <= _EXACT:
            return int(value)
        as_float = float(value)
        if Decimal(repr(as_float)) == value:
            return as_float
        return {"__d__": str(value)}
    if isinstance(value, bytes):
        return {"__b__": base64.b64encode(value).decode()}
    if isinstance(value, (set, frozenset)):
        return {"__set__": [encode(v) for v in sorted(value, key=sort_key)]}
    if isinstance(value, dict):
        return {k: encode(v) for k, v in value.items()}
    if isinstance(value, list):
        return [encode(v) for v in value]
    return value


def decode(value: Any) -> Any:
    if isinstance(value, bool) or value is None or isinstance(value, str):
        return value
    if isinstance(value, int):
        return Decimal(value)
    if isinstance(value, float):
        return Decimal(repr(value))
    if isinstance(value, list):
        return [decode(v) for v in value]
    if isinstance(value, dict):
        if len(value) == 1:
            if "__d__" in value:
                return Decimal(value["__d__"])
            if "__b__" in value:
                return base64.b64decode(value["__b__"])
            if "__set__" in value:
                return {decode(v) for v in value["__set__"]}
        return {k: decode(v) for k, v in value.items()}
    return value


def _keystr(value: Any) -> str:
    if isinstance(value, Decimal):
        return format(value.normalize(), "f") if value else "0"
    if isinstance(value, bytes):
        return value.hex()
    return str(value)


class _Conflict(Exception):
    """Another writer changed the item between our read and write; re-read and retry."""


# ---- storage backends --------------------------------------------------------------------
# A store holds one logical table's items, keyed by (hash, range) strings, and offers an
# optimistic read/write: ``get`` returns a token that ``put``/``delete`` hand back.


class _Store:
    def txn(self) -> contextlib.AbstractContextManager[Any]:
        return contextlib.nullcontext()

    def get(self, pk: str, sk: str) -> tuple[dict[str, Any] | None, Any]:
        raise NotImplementedError

    def upsert(self, pk: str, sk: str, item: dict[str, Any]) -> None:
        raise NotImplementedError

    def put(self, pk: str, sk: str, item: dict[str, Any], token: Any) -> None:
        raise NotImplementedError

    def delete(self, pk: str, sk: str, token: Any) -> None:
        raise NotImplementedError

    def partition(self, pk: str) -> Iterator[dict[str, Any]]:
        raise NotImplementedError

    def with_attr(self, attr: str, value: Any) -> Iterator[dict[str, Any]]:
        """Items whose top-level ``attr`` equals ``value`` (a superset is fine; callers re-check)."""
        raise NotImplementedError

    def everything(self) -> Iterator[dict[str, Any]]:
        raise NotImplementedError


_SQLITE_LOCKS: dict[str, tuple[sqlite3.Connection, threading.RLock]] = {}
_SQLITE_GUARD = threading.Lock()


def _sqlite_connection(path: str) -> tuple[sqlite3.Connection, threading.RLock]:
    with _SQLITE_GUARD:
        if path not in _SQLITE_LOCKS:
            if path != ":memory:":
                os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
            conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None, timeout=30)
            if path != ":memory:":
                conn.execute("PRAGMA journal_mode=WAL")
            conn.execute(
                "CREATE TABLE IF NOT EXISTS items (tbl TEXT NOT NULL, pk TEXT NOT NULL, "
                "sk TEXT NOT NULL, body TEXT NOT NULL, PRIMARY KEY (tbl, pk, sk))"
            )
            _SQLITE_LOCKS[path] = (conn, threading.RLock())
        return _SQLITE_LOCKS[path]


class _SqliteStore(_Store):
    def __init__(self, path: str, table: str):
        self._conn, self._lock = _sqlite_connection(path)
        self._table = table

    @contextlib.contextmanager
    def txn(self) -> Iterator[None]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            self._conn.execute("COMMIT")

    def _rows(self, sql: str, args: tuple[Any, ...]) -> Iterator[dict[str, Any]]:
        with self._lock:
            bodies = [r[0] for r in self._conn.execute(sql, args).fetchall()]
        for body in bodies:
            yield decode(json.loads(body))

    def get(self, pk: str, sk: str) -> tuple[dict[str, Any] | None, Any]:
        with self._lock:
            row = self._conn.execute(
                "SELECT body FROM items WHERE tbl=? AND pk=? AND sk=?", (self._table, pk, sk)
            ).fetchone()
        return (decode(json.loads(row[0])) if row else None), None

    def upsert(self, pk: str, sk: str, item: dict[str, Any]) -> None:
        with self._lock:
            self._conn.execute(
                "INSERT OR REPLACE INTO items (tbl, pk, sk, body) VALUES (?,?,?,?)",
                (self._table, pk, sk, json.dumps(encode(item))),
            )

    def put(self, pk: str, sk: str, item: dict[str, Any], token: Any) -> None:
        self.upsert(pk, sk, item)  # callers hold txn(), which is exclusive

    def delete(self, pk: str, sk: str, token: Any) -> None:
        with self._lock:
            self._conn.execute(
                "DELETE FROM items WHERE tbl=? AND pk=? AND sk=?", (self._table, pk, sk)
            )

    def partition(self, pk: str) -> Iterator[dict[str, Any]]:
        return self._rows("SELECT body FROM items WHERE tbl=? AND pk=?", (self._table, pk))

    def with_attr(self, attr: str, value: Any) -> Iterator[dict[str, Any]]:
        if isinstance(value, str) and '"' not in attr:
            return self._rows(
                "SELECT body FROM items WHERE tbl=? AND json_extract(body, ?) = ?",
                (self._table, f'$."{attr}"', value),
            )
        return self.everything()

    def everything(self) -> Iterator[dict[str, Any]]:
        return self._rows("SELECT body FROM items WHERE tbl=?", (self._table,))


def _status(error: BaseException) -> int | None:
    code = getattr(error, "status_code", None)
    return code if isinstance(code, int) else None


def _if_not_modified() -> Any:
    try:
        from azure.core import MatchConditions

        return MatchConditions.IfNotModified
    except ImportError:  # the SDK is absent only in tests, against a fake container
        return "IfNotModified"


class _CosmosStore(_Store):
    """One Cosmos container; doc ``{"id", "pk", "item", ["ttl"]}``, partitioned on ``/pk``.

    The item lives under ``item`` so its attributes never collide with Cosmos' own (``id``,
    ``_etag``, ``_ts``, ...). ``pk`` is the table hash key; ``id`` joins the hash and range keys.
    """

    def __init__(self, container: Any):
        self._c = container

    @staticmethod
    def _id(pk: str, sk: str) -> str:
        return f"{quote(pk, safe='')}|{quote(sk, safe='')}"

    def _doc(self, pk: str, sk: str, item: dict[str, Any]) -> dict[str, Any]:
        doc: dict[str, Any] = {"id": self._id(pk, sk), "pk": pk, "item": encode(item)}
        expiry = item.get("ttl")
        if isinstance(expiry, Decimal) and not isinstance(expiry, bool):
            # Cosmos wants seconds-from-now, DynamoDB an epoch; the container has default_ttl -1.
            doc["ttl"] = max(1, int(expiry) - int(time.time()))
        return doc

    def get(self, pk: str, sk: str) -> tuple[dict[str, Any] | None, Any]:
        try:
            doc = self._c.read_item(item=self._id(pk, sk), partition_key=pk)
        except Exception as e:  # noqa: BLE001 - only 404 means "absent"
            if _status(e) == 404:
                return None, None
            raise
        return decode(doc["item"]), doc.get("_etag")

    def upsert(self, pk: str, sk: str, item: dict[str, Any]) -> None:
        self._c.upsert_item(self._doc(pk, sk, item))

    def put(self, pk: str, sk: str, item: dict[str, Any], token: Any) -> None:
        doc = self._doc(pk, sk, item)
        try:
            if token is None:
                self._c.create_item(doc)
            else:
                self._c.replace_item(item=doc["id"], body=doc, etag=token,
                                     match_condition=_if_not_modified())
        except Exception as e:  # noqa: BLE001
            if _status(e) in (409, 412) or (token is not None and _status(e) == 404):
                raise _Conflict from e
            raise

    def delete(self, pk: str, sk: str, token: Any) -> None:
        kwargs: dict[str, Any] = {}
        if token is not None:
            kwargs = {"etag": token, "match_condition": _if_not_modified()}
        try:
            self._c.delete_item(item=self._id(pk, sk), partition_key=pk, **kwargs)
        except Exception as e:  # noqa: BLE001
            if _status(e) == 404:
                if token is not None:
                    raise _Conflict from e
                return
            if _status(e) == 412:
                raise _Conflict from e
            raise

    def _query(self, sql: str, params: list[dict[str, Any]], pk: str | None) -> Iterator[dict[str, Any]]:
        kwargs: dict[str, Any] = {"partition_key": pk} if pk is not None else {
            "enable_cross_partition_query": True}
        for doc in self._c.query_items(query=sql, parameters=params, **kwargs):
            yield decode(doc["item"])

    def partition(self, pk: str) -> Iterator[dict[str, Any]]:
        return self._query("SELECT * FROM c WHERE c.pk = @pk", [{"name": "@pk", "value": pk}], pk)

    def with_attr(self, attr: str, value: Any) -> Iterator[dict[str, Any]]:
        if attr.replace("_", "a").isalnum() and isinstance(value, (str, Decimal)) \
                and not isinstance(value, bool):
            return self._query(f'SELECT * FROM c WHERE c.item["{attr}"] = @v',
                               [{"name": "@v", "value": encode(value)}], None)
        return self.everything()

    def everything(self) -> Iterator[dict[str, Any]]:
        return self._query("SELECT * FROM c", [], None)


class _MongoStore(_Store):
    """One MongoDB-protocol collection; doc ``{"_id", "pk", "sk", "item", "v", ["expireAt"]}``.

    The item lives under ``item`` so its attributes never collide with Mongo's. ``_id`` joins the
    percent-encoded hash and range keys. ``v`` is a per-document version bumped by every write: it is
    the optimistic token (``put``/``delete`` filter on it, so a stale writer matches nothing and
    raises :class:`_Conflict`). No transactions: every write touches exactly one document.
    """

    def __init__(self, collection: Any):
        self._c = collection

    @staticmethod
    def _id(pk: str, sk: str) -> str:
        return f"{quote(pk, safe='')}|{quote(sk, safe='')}"

    @staticmethod
    def _fields(pk: str, sk: str, item: dict[str, Any]) -> tuple[dict[str, Any], dict[str, Any]]:
        """``($set, $unset)`` for one write."""
        fields: dict[str, Any] = {"pk": pk, "sk": sk, "item": encode(item)}
        expiry = item.get("ttl")
        if isinstance(expiry, Decimal) and not isinstance(expiry, bool):
            fields["expireAt"] = datetime.fromtimestamp(int(expiry), tz=timezone.utc)
            return fields, {}
        return fields, {"expireAt": ""}

    def get(self, pk: str, sk: str) -> tuple[dict[str, Any] | None, Any]:
        doc = self._c.find_one({"_id": self._id(pk, sk)})
        if doc is None:
            return None, None
        return decode(doc["item"]), doc.get("v", 0)

    def _write(self, pk: str, sk: str, item: dict[str, Any], flt: dict[str, Any], upsert: bool) -> Any:
        fields, unset = self._fields(pk, sk, item)
        update: dict[str, Any] = {"$set": fields, "$inc": {"v": 1}}
        if unset:
            update["$unset"] = unset
        return self._c.update_one(flt, update, upsert=upsert)

    def upsert(self, pk: str, sk: str, item: dict[str, Any]) -> None:
        self._write(pk, sk, item, {"_id": self._id(pk, sk)}, True)

    def put(self, pk: str, sk: str, item: dict[str, Any], token: Any) -> None:
        _id = self._id(pk, sk)
        if token is None:
            fields, _ = self._fields(pk, sk, item)
            try:
                self._c.insert_one({"_id": _id, "v": 1, **fields})
            except Exception as e:  # noqa: BLE001 - only a duplicate key means "someone created it"
                if type(e).__name__ == "DuplicateKeyError":
                    raise _Conflict from e
                raise
            return
        if self._write(pk, sk, item, {"_id": _id, "v": token}, False).matched_count == 0:
            raise _Conflict

    def delete(self, pk: str, sk: str, token: Any) -> None:
        flt: dict[str, Any] = {"_id": self._id(pk, sk)}
        if token is not None:
            flt["v"] = token
        if self._c.delete_one(flt).deleted_count == 0 and token is not None:
            raise _Conflict

    def _docs(self, flt: dict[str, Any]) -> Iterator[dict[str, Any]]:
        for doc in self._c.find(flt):
            yield decode(doc["item"])

    def partition(self, pk: str) -> Iterator[dict[str, Any]]:
        return self._docs({"pk": pk})

    def with_attr(self, attr: str, value: Any) -> Iterator[dict[str, Any]]:
        if attr.replace("_", "a").isalnum() and isinstance(value, (str, Decimal)) \
                and not isinstance(value, bool):
            return self._docs({f"item.{attr}": encode(value)})
        return self.everything()

    def everything(self) -> Iterator[dict[str, Any]]:
        return self._docs({})


# ---- the Table ---------------------------------------------------------------------------

_IGNORED = {"ConsistentRead", "ReturnConsumedCapacity", "ReturnItemCollectionMetrics",
            "ReturnValuesOnConditionCheckFailure"}
_ATTEMPTS = 20


def _check_kwargs(op: str, kwargs: Mapping[str, Any], allowed: Iterable[str]) -> None:
    for k in kwargs:
        if k not in _IGNORED and k not in allowed:
            raise NotImplementedError(f"{op}: argument {k!r} is not supported by this table backend")


class DocumentTable:
    """The subset of boto3's ``dynamodb.Table`` that strandly uses, over a :class:`_Store`."""

    def __init__(self, name: str, spec: TableSpec, store: _Store):
        self.name = self.table_name = name
        self.spec = spec
        self._store = store

    def __repr__(self) -> str:
        return f"{type(self._store).__name__[1:]}Table({self.name!r})"

    # -- keys
    def _keycheck(self, source: Mapping[str, Any], what: str) -> tuple[Any, Any]:
        spec = self.spec
        want = {spec.hash} | ({spec.range} if spec.range else set())
        if what == "Key" and set(source) != want:
            raise ValueError(f"The provided key element does not match the schema: {sorted(source)} "
                             f"(table key is {sorted(want)})")
        out = []
        for attr in (spec.hash, spec.range):
            if attr is None:
                out.append(None)
                continue
            v = source.get(attr, MISSING)
            if v is MISSING:
                raise ValueError(f"One or more parameter values are not valid: missing key {attr!r}")
            if isinstance(v, bool) or not isinstance(v, (str, Decimal, bytes)) or v == "" or v == b"":
                raise ValueError(f"key attribute {attr!r} must be a non-empty string, number or binary")
            out.append(v)
        return out[0], out[1]

    def _ks(self, source: Mapping[str, Any], what: str = "Key") -> tuple[str, str, dict[str, Any]]:
        h, r = self._keycheck(source, what)
        key = {self.spec.hash: h, **({self.spec.range: r} if self.spec.range else {})}
        return _keystr(h), "" if r is None else _keystr(r), key

    def _mutate(self, key: tuple[str, str], fn: Callable[[dict[str, Any] | None], Any]) -> Any:
        """Run ``fn(current)`` and write what it returns (``None`` deletes), atomically.

        ``fn`` returns ``(new_item | None, result)``; it may raise to abort. Retries on conflict.
        """
        pk, sk = key
        for _attempt in range(_ATTEMPTS):
            try:
                with self._store.txn():
                    current, token = self._store.get(pk, sk)
                    new, result = fn(current)
                    if new is None:
                        if current is not None:
                            self._store.delete(pk, sk, token)
                    else:
                        self._store.put(pk, sk, new, token)
                    return result
            except _Conflict:
                continue
        raise RuntimeError(f"table {self.name}: too much write contention on {key!r}")

    @staticmethod
    def _condition(kwargs: Mapping[str, Any]) -> Condition | None:
        expr = kwargs.get("ConditionExpression")
        if expr is None:
            return None
        return Condition.parse(expr, kwargs.get("ExpressionAttributeNames"),
                               kwargs.get("ExpressionAttributeValues"))

    @staticmethod
    def _returned(kwargs: Mapping[str, Any], old: Any, new: Any, touched: set[str] | None = None) -> dict[str, Any]:
        mode = kwargs.get("ReturnValues") or "NONE"
        if mode == "NONE":
            return {}
        pick = {"ALL_OLD": old, "ALL_NEW": new}
        if mode in pick:
            return {"Attributes": pick[mode]} if pick[mode] is not None else {}
        if mode in ("UPDATED_NEW", "UPDATED_OLD") and touched is not None:
            src = new if mode == "UPDATED_NEW" else old
            return {"Attributes": {k: v for k, v in (src or {}).items() if k in touched}} if src else {}
        raise NotImplementedError(f"ReturnValues={mode!r} is not supported by this table backend")

    # -- writes
    def put_item(self, **kwargs: Any) -> dict[str, Any]:
        _check_kwargs("put_item", kwargs, {
            "Item", "ConditionExpression", "ExpressionAttributeNames",
            "ExpressionAttributeValues", "ReturnValues"})
        item = normalize(kwargs["Item"])
        pk, sk, _ = self._ks(item, "Item")
        cond = self._condition(kwargs)
        if cond is None and (kwargs.get("ReturnValues") or "NONE") == "NONE":
            self._store.upsert(pk, sk, item)
            return {"ResponseMetadata": {"HTTPStatusCode": 200}}

        def fn(cur: dict[str, Any] | None) -> tuple[dict[str, Any], dict[str, Any]]:
            if cond is not None and not cond.matches(cur):
                raise ConditionalCheckFailedException("PutItem")
            return item, self._returned(kwargs, cur, item)

        out = self._mutate((pk, sk), fn)
        return {**out, "ResponseMetadata": {"HTTPStatusCode": 200}}

    def delete_item(self, **kwargs: Any) -> dict[str, Any]:
        _check_kwargs("delete_item", kwargs, {
            "Key", "ConditionExpression", "ExpressionAttributeNames",
            "ExpressionAttributeValues", "ReturnValues"})
        key = normalize(kwargs["Key"])
        pk, sk, _ = self._ks(key)
        cond = self._condition(kwargs)
        if cond is None and (kwargs.get("ReturnValues") or "NONE") == "NONE":
            self._store.delete(pk, sk, None)
            return {"ResponseMetadata": {"HTTPStatusCode": 200}}

        def fn(cur: dict[str, Any] | None) -> tuple[None, dict[str, Any]]:
            if cond is not None and not cond.matches(cur):
                raise ConditionalCheckFailedException("DeleteItem")
            return None, self._returned(kwargs, cur, None)

        out = self._mutate((pk, sk), fn)
        return {**out, "ResponseMetadata": {"HTTPStatusCode": 200}}

    def update_item(self, **kwargs: Any) -> dict[str, Any]:
        _check_kwargs("update_item", kwargs, {
            "Key", "UpdateExpression", "ConditionExpression", "ExpressionAttributeNames",
            "ExpressionAttributeValues", "ReturnValues"})
        key = normalize(kwargs["Key"])
        pk, sk, key_attrs = self._ks(key)
        expr = kwargs.get("UpdateExpression")
        if not expr:
            raise NotImplementedError("update_item without UpdateExpression (AttributeUpdates) is not supported")
        cond = self._condition(kwargs)
        names, values = kwargs.get("ExpressionAttributeNames"), kwargs.get("ExpressionAttributeValues")

        def fn(cur: dict[str, Any] | None) -> tuple[dict[str, Any], dict[str, Any]]:
            if cond is not None and not cond.matches(cur):
                raise ConditionalCheckFailedException("UpdateItem")
            new, touched = apply_update(expr, cur if cur is not None else dict(key_attrs), names, values)
            if any(new.get(k) != v for k, v in key_attrs.items()):
                raise ValueError("One or more parameter values were invalid: cannot update a key attribute")
            return new, self._returned(kwargs, cur, new, touched)

        out = self._mutate((pk, sk), fn)
        return {**out, "ResponseMetadata": {"HTTPStatusCode": 200}}

    # -- reads
    def get_item(self, **kwargs: Any) -> dict[str, Any]:
        _check_kwargs("get_item", kwargs, {"Key", "ProjectionExpression", "ExpressionAttributeNames"})
        pk, sk, _ = self._ks(normalize(kwargs["Key"]))
        item, _token = self._store.get(pk, sk)
        out: dict[str, Any] = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        if item is not None:
            out["Item"] = project(item, kwargs.get("ProjectionExpression"),
                                  kwargs.get("ExpressionAttributeNames"))
        return out

    def query(self, **kwargs: Any) -> dict[str, Any]:
        _check_kwargs("query", kwargs, {
            "KeyConditionExpression", "IndexName", "FilterExpression", "ProjectionExpression",
            "ExpressionAttributeNames", "ExpressionAttributeValues", "Limit", "ScanIndexForward",
            "ExclusiveStartKey", "Select"})
        names, values = kwargs.get("ExpressionAttributeNames"), kwargs.get("ExpressionAttributeValues")
        if kwargs.get("KeyConditionExpression") is None:
            raise ValueError("Either the KeyConditions or KeyConditionExpression parameter must be specified")
        keycond = Condition.parse(kwargs["KeyConditionExpression"], names, values)
        index = self.spec.index(kwargs["IndexName"]) if kwargs.get("IndexName") else None
        hash_attr = index.hash if index else self.spec.hash
        range_attr = index.range if index else self.spec.range
        hv = keycond.equality(hash_attr)
        if hv is MISSING:
            raise ValueError(f"Query condition missed key schema element: {hash_attr}")

        if index is None:
            rows = self._store.partition(_keystr(hv))
        else:
            rows = self._store.with_attr(hash_attr, hv)
        order_attrs = [a for a in (hash_attr, range_attr) if a]
        found = [r for r in rows if all(a in r for a in order_attrs) and keycond.matches(r)]

        def pos(item: Mapping[str, Any]) -> tuple[Any, ...]:
            tail = [sort_key(item[a]) for a in (self.spec.hash, self.spec.range) if a]
            return (sort_key(item[range_attr]) if range_attr else (0, ""), *tail)

        forward = kwargs.get("ScanIndexForward", True)
        found.sort(key=pos, reverse=not forward)
        return self._page(found, pos, kwargs, forward, order_attrs)

    def scan(self, **kwargs: Any) -> dict[str, Any]:
        _check_kwargs("scan", kwargs, {
            "FilterExpression", "ProjectionExpression", "ExpressionAttributeNames",
            "ExpressionAttributeValues", "Limit", "ExclusiveStartKey", "IndexName", "Select"})
        index = self.spec.index(kwargs["IndexName"]) if kwargs.get("IndexName") else None
        index_attrs = [a for a in ((index.hash, index.range) if index else ()) if a]
        rows = [r for r in self._store.everything() if all(a in r for a in index_attrs)]

        def pos(item: Mapping[str, Any]) -> tuple[Any, ...]:
            return tuple(sort_key(item[a]) for a in (self.spec.hash, self.spec.range) if a)

        rows.sort(key=pos)
        return self._page(rows, pos, kwargs, True, index_attrs)

    def _page(
        self, rows: list[dict[str, Any]], pos: Callable[[Mapping[str, Any]], tuple[Any, ...]],
        kwargs: Mapping[str, Any], forward: bool, extra_key_attrs: list[str],
    ) -> dict[str, Any]:
        start = kwargs.get("ExclusiveStartKey")
        if start:
            start_pos = pos(normalize(start))
            rows = [r for r in rows if (pos(r) > start_pos if forward else pos(r) < start_pos)]
        limit = kwargs.get("Limit")
        if limit is not None and limit < 1:
            raise ValueError("Limit must be greater than or equal to 1")
        evaluated = rows if limit is None else rows[:limit]
        more = limit is not None and len(rows) > limit
        names, values = kwargs.get("ExpressionAttributeNames"), kwargs.get("ExpressionAttributeValues")
        flt = kwargs.get("FilterExpression")
        cond = Condition.parse(flt, names, values) if flt is not None else None
        kept = [r for r in evaluated if cond is None or cond.matches(r)]
        select = kwargs.get("Select")
        if select not in (None, "ALL_ATTRIBUTES", "ALL_PROJECTED_ATTRIBUTES", "COUNT"):
            raise NotImplementedError(f"Select={select!r} is not supported by this table backend")
        out: dict[str, Any] = {"Count": len(kept), "ScannedCount": len(evaluated),
                               "ResponseMetadata": {"HTTPStatusCode": 200}}
        if select != "COUNT":
            out["Items"] = [project(r, kwargs.get("ProjectionExpression"), names) for r in kept]
        if more and evaluated:
            last = evaluated[-1]
            attrs = [a for a in (self.spec.hash, self.spec.range) if a]
            out["LastEvaluatedKey"] = {a: last[a] for a in [*attrs, *extra_key_attrs] if a in last}
        return out

    def batch_get(self, keys: list[Mapping[str, Any]], projection: str | None = None,
                  names: Mapping[str, str] | None = None) -> list[dict[str, Any]]:
        out = []
        for key in keys:
            item = self.get_item(Key=dict(key), **({"ProjectionExpression": projection,
                                                    "ExpressionAttributeNames": names}
                                                   if projection else {})).get("Item")
            if item is not None:
                out.append(item)
        return out


class TableResource:
    """Stand-in for boto3's ``dynamodb`` service resource on non-AWS platforms.

    Offers what ``SessionTitleStore`` uses: ``Table(name)`` and ``batch_get_item``.
    """

    def __init__(self, tables: Mapping[str, str | TableSpec], *, env: Mapping[str, str] | None = None,
                 region: str | None = None):
        self._specs = dict(tables)
        self._env = env
        self._region = region
        self._open: dict[str, DocumentTable] = {}

    def Table(self, name: str) -> DocumentTable:  # noqa: N802 - boto3's spelling
        if name not in self._open:
            if name not in self._specs:
                raise ValueError(f"table {name!r} is not registered with this resource")
            self._open[name] = _open_document_table(name, self._specs[name], self._env)
        return self._open[name]

    def batch_get_item(self, *, RequestItems: Mapping[str, Mapping[str, Any]], **_: Any) -> dict[str, Any]:  # noqa: N803
        responses = {
            name: self.Table(name).batch_get(
                list(req["Keys"]), req.get("ProjectionExpression"), req.get("ExpressionAttributeNames"))
            for name, req in RequestItems.items()
        }
        return {"Responses": responses, "UnprocessedKeys": {}}


# ---- factory -----------------------------------------------------------------------------

_COSMOS_CLIENTS: dict[tuple[str, bool], Any] = {}


def _table_backend(plat: str, env: Mapping[str, str]) -> str:
    if plat == AWS:
        return "dynamodb"
    explicit = (env.get(BACKEND_ENV) or "").strip().lower()
    if plat == AZURE:
        # Cosmos DB for NoSQL by default; Cosmos DB for MongoDB vCore is selectable.
        return "mongo" if explicit == "mongo" else "cosmos"
    if explicit:
        if explicit not in ("sqlite", "dynamodb", "mongo"):
            raise ValueError(f"{BACKEND_ENV}={explicit!r}: expected sqlite, dynamodb or mongo")
        return explicit
    return "dynamodb" if env.get("AWS_ENDPOINT_URL_DYNAMODB") or env.get("AWS_ENDPOINT_URL") else "sqlite"


def _cosmos_container(name: str, env: Mapping[str, str]) -> Any:
    endpoint = env.get(COSMOS_ENDPOINT_ENV)
    if not endpoint:
        raise RuntimeError(f"{COSMOS_ENDPOINT_ENV} is required on the azure platform")
    key = env.get(COSMOS_KEY_ENV) or ""
    cache_key = (endpoint, bool(key))
    try:
        from azure.cosmos import CosmosClient, PartitionKey
    except ImportError as e:
        raise RuntimeError("the azure platform needs the 'azure' extra: pip install 'strands-factory[azure]'") from e
    if cache_key not in _COSMOS_CLIENTS:
        if key:
            credential: Any = key
        else:
            from azure.identity import DefaultAzureCredential

            credential = DefaultAzureCredential()
        _COSMOS_CLIENTS[cache_key] = CosmosClient(endpoint, credential=credential)
    client = _COSMOS_CLIENTS[cache_key]
    database_name = env.get(COSMOS_DATABASE_ENV) or DEFAULT_COSMOS_DATABASE
    if (env.get(COSMOS_CREATE_ENV) or "").strip().lower() in ("1", "true", "yes"):
        database = client.create_database_if_not_exists(database_name)
        return database.create_container_if_not_exists(
            id=name, partition_key=PartitionKey(path=PARTITION_PATH), default_ttl=-1)
    return client.get_database_client(database_name).get_container_client(name)


_MONGO_CLIENTS: dict[str, Any] = {}
_MONGO_INDEXED: set[tuple[str, str, str]] = set()


def _mongo_collection(name: str, env: Mapping[str, str]) -> Any:
    uri = env.get(MONGO_URI_ENV)
    if not uri:
        raise RuntimeError(f"{MONGO_URI_ENV} is required for {BACKEND_ENV}=mongo")
    try:
        from pymongo import MongoClient
    except ImportError as e:
        raise RuntimeError("the mongo backend needs the 'mongo' extra: pip install 'strands-factory[mongo]'") from e
    if uri not in _MONGO_CLIENTS:
        _MONGO_CLIENTS[uri] = MongoClient(uri, tz_aware=True)
    database = env.get(MONGO_DATABASE_ENV) or DEFAULT_MONGO_DATABASE
    collection = _MONGO_CLIENTS[uri][database][name]
    marker = (uri, database, name)
    if marker not in _MONGO_INDEXED:  # idempotent; once per process
        collection.create_index("pk")
        collection.create_index("sk")
        with contextlib.suppress(Exception):  # TTL indexes: absent on some servers; items just linger
            collection.create_index("expireAt", expireAfterSeconds=0)
        _MONGO_INDEXED.add(marker)
    return collection


def _open_document_table(name: str, key: str | TableSpec | None,
                         env: Mapping[str, str] | None, config: Any = None) -> DocumentTable:
    environ = env if env is not None else os.environ
    plat = platform_name(dict(environ))
    spec = resolve_spec(key, name, config)
    backend = _table_backend(plat, environ)
    if backend == "cosmos":
        return DocumentTable(name, spec, _CosmosStore(_cosmos_container(name, environ)))
    if backend == "mongo":
        return DocumentTable(name, spec, _MongoStore(_mongo_collection(name, environ)))
    if backend == "sqlite":
        path = environ.get(SQLITE_PATH_ENV) or DEFAULT_SQLITE_PATH
        return DocumentTable(name, spec, _SqliteStore(path, name))
    raise ValueError(f"backend {backend!r} has no document table")


def open_table(
    name: str, *, region: str | None = None, key: str | TableSpec | None = None,
    env: Mapping[str, str] | None = None, config: Any = None,
) -> Any:
    """A ``Table``-compatible object for ``name`` on the configured platform.

    ``key`` (a role from :data:`ROLES` or a :class:`TableSpec`) is required off AWS unless ``config``
    names ``name`` as one of its tables; on AWS and DynamoDB Local DynamoDB supplies the schema.
    """
    environ = env if env is not None else os.environ
    plat = platform_name(dict(environ))
    if _table_backend(plat, environ) == "dynamodb":
        import boto3

        session = boto3.Session(region_name=region) if region else boto3.Session()
        return session.resource("dynamodb").Table(name)
    return _open_document_table(name, key, env, config)


def open_resource(
    tables: Mapping[str, str | TableSpec], *, region: str | None = None,
    env: Mapping[str, str] | None = None,
) -> Any:
    """The boto3 ``dynamodb`` service resource, or a :class:`TableResource` over ``tables``
    (``{table name: role or spec}``) off AWS."""
    environ = env if env is not None else os.environ
    if _table_backend(platform_name(dict(environ)), environ) == "dynamodb":
        import boto3

        session = boto3.Session(region_name=region) if region else boto3.Session()
        return session.resource("dynamodb")
    return TableResource(tables, env=env, region=region)


__all__ = [
    "DocumentTable", "Index", "ROLES", "TableResource", "TableSpec", "decode", "encode",
    "open_resource", "open_table", "resolve_spec",
]
