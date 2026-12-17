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

    def query_items(self, query: str, parameters: list[dict[str, Any]] | None = None,
                    partition_key: str | None = None, enable_cross_partition_query: bool = False,
                    **_: Any) -> list[dict[str, Any]]:
        self.calls.append("query")
        params = {p["name"]: p["value"] for p in parameters or []}
        docs = [d for (pk, _id), d in self.docs.items() if partition_key in (None, pk)]
        if partition_key is None and not enable_cross_partition_query:
            raise FakeCosmosError(400, "cross partition query not enabled")
        if "c.pk = @pk" in query:
            docs = [d for d in docs if d["pk"] == params["@pk"]]
        elif m := re.search(r'c\.item\["(\w+)"\] = @v', query):
            docs = [d for d in docs if d["item"].get(m.group(1)) == params["@v"]]
        elif query.strip() != "SELECT * FROM c":
            raise AssertionError(f"fake cannot run {query!r}")
        return copy.deepcopy(docs)
