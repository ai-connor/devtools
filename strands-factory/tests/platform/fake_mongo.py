"""An in-memory stand-in for a ``pymongo`` ``Collection`` (just the calls the Mongo stores make).

Real semantics for the filters the stores use (equality on top-level and dotted fields, ``$in``,
``$regex``), ``$set`` / ``$inc`` / ``$unset`` updates with ``upsert``, and duplicate ``_id`` errors.
No pymongo needed: ``DuplicateKeyError`` is defined here (the stores match it by class name).
``before_write`` runs just before every write, to inject a racing writer.
"""

from __future__ import annotations

import copy
import re
from collections.abc import Callable
from typing import Any


class DuplicateKeyError(Exception):
    pass


class _Result:
    def __init__(self, matched: int = 0, modified: int = 0, deleted: int = 0, upserted: Any = None):
        self.matched_count, self.modified_count, self.deleted_count = matched, modified, deleted
        self.upserted_id = upserted


def _get(doc: dict[str, Any], path: str) -> Any:
    cur: Any = doc
    for part in path.split("."):
        if not isinstance(cur, dict) or part not in cur:
            return _MISSING
        cur = cur[part]
    return cur


_MISSING = object()


def _matches(doc: dict[str, Any], flt: dict[str, Any]) -> bool:
    for key, want in flt.items():
        have = _get(doc, key)
        if isinstance(want, dict) and want and all(k.startswith("$") for k in want):
            for op, arg in want.items():
                if op == "$in":
                    if have not in arg:
                        return False
                elif op == "$regex":
                    if not isinstance(have, str) or not re.search(arg, have):
                        return False
                else:
                    raise NotImplementedError(op)
        elif have is _MISSING or have != want or isinstance(have, bool) != isinstance(want, bool):
            return False
    return True


class _Cursor:
    def __init__(self, docs: list[dict[str, Any]]):
        self._docs = docs

    def sort(self, key: str, direction: int = 1) -> _Cursor:
        self._docs.sort(key=lambda d: _get(d, key), reverse=direction < 0)
        return self

    def limit(self, n: int) -> _Cursor:
        self._docs = self._docs[:n]
        return self

    def __iter__(self):
        return iter(self._docs)


class FakeCollection:
    def __init__(self) -> None:
        self.docs: dict[Any, dict[str, Any]] = {}
        self.indexes: list[tuple[Any, dict[str, Any]]] = []
        self.calls: list[str] = []
        self.before_write: Callable[[], None] | None = None

    def _hook(self) -> None:
        hook, self.before_write = self.before_write, None  # fire once, not recursively
        if hook:
            hook()

    def create_index(self, keys: Any, **kw: Any) -> str:
        self.indexes.append((keys, kw))
        return str(keys)

    def find_one(self, flt: dict[str, Any]) -> dict[str, Any] | None:
        self.calls.append("find_one")
        for doc in self.docs.values():
            if _matches(doc, flt):
                return copy.deepcopy(doc)
        return None

    def find(self, flt: dict[str, Any] | None = None) -> _Cursor:
        self.calls.append("find")
        return _Cursor([copy.deepcopy(d) for d in self.docs.values() if _matches(d, flt or {})])

    def insert_one(self, doc: dict[str, Any]) -> Any:
        self._hook()
        self.calls.append("insert")
        if doc["_id"] in self.docs:
            raise DuplicateKeyError(f"duplicate key {doc['_id']!r}")
        self.docs[doc["_id"]] = copy.deepcopy(doc)
        return _Result(upserted=doc["_id"])

    def update_one(self, flt: dict[str, Any], update: dict[str, Any], upsert: bool = False) -> _Result:
        self._hook()
        self.calls.append("update")
        target = next((d for d in self.docs.values() if _matches(d, flt)), None)
        created = target is None
        if created:
            if not upsert:
                return _Result()
            target = {k: v for k, v in flt.items() if not (isinstance(v, dict) or "." in k)}
        for key, value in (update.get("$set") or {}).items():
            target[key] = copy.deepcopy(value)
        for key, by in (update.get("$inc") or {}).items():
            target[key] = target.get(key, 0) + by
        for key in update.get("$unset") or {}:
            target.pop(key, None)
        self.docs[target["_id"]] = target
        return _Result(matched=0 if created else 1, modified=1, upserted=target["_id"] if created else None)

    def delete_one(self, flt: dict[str, Any]) -> _Result:
        self._hook()
        self.calls.append("delete")
        for _id, doc in list(self.docs.items()):
            if _matches(doc, flt):
                del self.docs[_id]
                return _Result(deleted=1)
        return _Result()


class FakeDatabase:
    def __init__(self) -> None:
        self.collections: dict[str, FakeCollection] = {}

    def __getitem__(self, name: str) -> FakeCollection:
        return self.collections.setdefault(name, FakeCollection())
