"""An in-memory stand-in for ``azure.cosmos.ContainerProxy`` (the calls platform/tables.py makes)."""

from __future__ import annotations

import copy
import json
import re
from typing import Any


class FakeCosmosError(Exception):
    def __init__(self, status_code: int, message: str = ""):
        super().__init__(f"{status_code} {message}")
        self.status_code = status_code


class FakeBatchError(FakeCosmosError):
    """Like ``CosmosBatchOperationError``: the failing operation's status, the others' 424."""

    def __init__(self, status_code: int, index: int, count: int):
        super().__init__(status_code, f"batch operation {index} failed")
        self.error_index = index
        self.operation_responses = [
            {"statusCode": status_code if i == index else 424} for i in range(count)
        ]


class FakeContainer:
    def __init__(self) -> None:
        self.docs: dict[tuple[str, str], dict[str, Any]] = {}
        self.calls: list[str] = []
        self._version = 0
        self.before_write: Any = None  # hook: called before every write (to simulate a racing writer)

    def _stamp(self, doc: dict[str, Any]) -> dict[str, Any]:
        self._version += 1
        doc = copy.deepcopy(json.loads(json.dumps(doc)))  # must be JSON-serialisable, like the wire
        doc["_etag"] = f'"{self._version}"'
        return doc

    def _hook(self) -> None:
        if self.before_write:
            hook, self.before_write = self.before_write, None
            hook()

    def read_item(self, item: str, partition_key: str) -> dict[str, Any]:
        self.calls.append("read")
        doc = self.docs.get((partition_key, item))
        if doc is None:
            raise FakeCosmosError(404)
        return copy.deepcopy(doc)

    def create_item(self, body: dict[str, Any]) -> dict[str, Any]:
        self.calls.append("create")
        self._hook()
        key = (body["pk"], body["id"])
        if key in self.docs:
            raise FakeCosmosError(409)
        self.docs[key] = self._stamp(body)
        return copy.deepcopy(self.docs[key])

    def upsert_item(self, body: dict[str, Any]) -> dict[str, Any]:
        self.calls.append("upsert")
        self._hook()
        self.docs[(body["pk"], body["id"])] = self._stamp(body)
        return copy.deepcopy(self.docs[(body["pk"], body["id"])])

    def replace_item(self, item: str, body: dict[str, Any], etag: str | None = None,
                     match_condition: Any = None) -> dict[str, Any]:
        self.calls.append("replace")
        self._hook()
        key = (body["pk"], item)
        cur = self.docs.get(key)
        if cur is None:
            raise FakeCosmosError(404)
        if etag is not None and cur["_etag"] != etag:
            raise FakeCosmosError(412)
        self.docs[key] = self._stamp(body)
        return copy.deepcopy(self.docs[key])

    def delete_item(self, item: str, partition_key: str, etag: str | None = None,
                    match_condition: Any = None) -> None:
        self.calls.append("delete")
        self._hook()
        cur = self.docs.get((partition_key, item))
        if cur is None:
            raise FakeCosmosError(404)
        if etag is not None and cur["_etag"] != etag:
            raise FakeCosmosError(412)
        del self.docs[(partition_key, item)]

    def execute_item_batch(self, batch_operations: list[tuple[Any, ...]],
                           partition_key: str, **_: Any) -> list[dict[str, Any]]:
        """All-or-nothing: operations see each other's effects, any failure undoes them all."""
        self.calls.append("batch")
        self._hook()
        saved = copy.deepcopy(self.docs)
        version = self._version
        try:
            for index, op in enumerate(batch_operations):
                kind, args = op[0], op[1]
                kwargs = op[2] if len(op) > 2 else {}
                etag = kwargs.get("if_match_etag")
                if kind == "create":
                    key, body = (args[0]["pk"], args[0]["id"]), args[0]
                    status = 409 if key in self.docs else 0
                elif kind in ("replace", "delete"):
                    body = args[1] if kind == "replace" else None
                    key = (partition_key, args[0])
                    cur = self.docs.get(key)
                    status = 404 if cur is None else 412 if etag and cur["_etag"] != etag else 0
                else:
                    raise AssertionError(f"fake batch cannot run {kind!r}")
                if status:
                    raise FakeBatchError(status, index, len(batch_operations))
                if key[0] != partition_key:
                    raise AssertionError("a batch stays in one partition")
                if body is None:
                    del self.docs[key]
                else:
                    self.docs[key] = self._stamp(body)
        except BaseException:
            self.docs = saved
            self._version = version
            raise
        return []

    def query_items(self, query: str, parameters: list[dict[str, Any]] | None = None,
                    partition_key: str | None = None, enable_cross_partition_query: bool = False,
                    **_: Any) -> list[dict[str, Any]]:
        self.calls.append("query")
        params = {p["name"]: p["value"] for p in parameters or []}
        docs = [d for (pk, _id), d in self.docs.items() if partition_key in (None, pk)]
        if partition_key is None and not enable_cross_partition_query:
            raise FakeCosmosError(400, "cross partition query not enabled")
        if "STARTSWITH(c.id, @prefix)" in query:
            docs = [d for d in docs if d["pk"] == params["@pk"] and d["id"].startswith(params["@prefix"])]
            docs.sort(key=lambda d: d["id"], reverse="DESC" in query.rsplit("ORDER BY", 1)[-1])
            if top := re.search(r"SELECT TOP (\d+) ", query):
                docs = docs[: int(top.group(1))]
        elif "c.id IN (@job, @check)" in query:
            docs = [d for d in docs if d["id"] in (params["@job"], params["@check"])]
        elif "c.pk = @pk" in query:
            docs = [d for d in docs if d["pk"] == params["@pk"]]
        elif m := re.search(r'c\.item\["(\w+)"\] = @v', query):
            docs = [d for d in docs if d["item"].get(m.group(1)) == params["@v"]]
        elif query.strip() != "SELECT * FROM c":
            raise AssertionError(f"fake cannot run {query!r}")
        return copy.deepcopy(docs)
