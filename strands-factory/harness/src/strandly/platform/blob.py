"""Azure Blob Storage backend for the session store (``strands.storage.Storage`` protocol).

Selected when ``STRANDLY_PLATFORM=azure``. ``STRANDLY_SESSION_BUCKET`` names the blob *container*;
``STRANDLY_AZURE_STORAGE_ACCOUNT_URL`` (``https://<account>.blob.core.windows.net``) plus
``DefaultAzureCredential`` (a managed identity on Container Apps) authenticate, or
``STRANDLY_AZURE_STORAGE_CONNECTION_STRING`` (Azurite, local dev). The SDK is imported lazily so the
``azure`` extra stays optional. Missing blobs read as ``None``; any other failure raises, and the
caller wraps it in the session store's fail-closed layer.
"""

from __future__ import annotations

import asyncio
import builtins
import re
from typing import Any

ACCOUNT_URL = "STRANDLY_AZURE_STORAGE_ACCOUNT_URL"
CONNECTION_STRING = "STRANDLY_AZURE_STORAGE_CONNECTION_STRING"


def _normalize(key: str) -> str:
    if "\\" in key:
        raise ValueError(f"invalid storage key {key!r}: backslashes are not allowed")
    normalized = re.sub(r"/+", "/", key).strip("/")
    if not normalized or ".." in normalized.split("/"):
        raise ValueError(f"invalid storage key {key!r}")
    return normalized


def container_client(container: str, values: dict[str, str | None]) -> Any:
    """A ``ContainerClient`` from a connection string, else the account URL and the default credential."""
    from azure.storage.blob import ContainerClient

    conn = values.get(CONNECTION_STRING)
    if conn:
        return ContainerClient.from_connection_string(conn, container_name=container)
    url = values.get(ACCOUNT_URL)
    if not url:
        raise RuntimeError(f"azure session store needs {ACCOUNT_URL} or {CONNECTION_STRING}")
    from azure.identity import DefaultAzureCredential

    return ContainerClient(url, container_name=container, credential=DefaultAzureCredential())


class AzureBlobStorage:
    """``Storage`` over one blob container. Blocking SDK calls run on a worker thread."""

    def __init__(self, container: str, client: Any | None = None, *, values: dict[str, str | None] | None = None):
        self._container = container
        self._client = client
        self._values = values or {}

    def _c(self) -> Any:
        if self._client is None:
            self._client = container_client(self._container, self._values)
        return self._client

    def read_bytes(self, key: str) -> bytes | None:
        """Synchronous read (the strands-free reader uses this); ``None`` for a missing blob."""
        from azure.core.exceptions import ResourceNotFoundError

        try:
            return bytes(self._c().download_blob(_normalize(key)).readall())
        except ResourceNotFoundError:
            return None

    async def write(self, key: str, data: bytes) -> None:
        await asyncio.to_thread(self._c().upload_blob, _normalize(key), data, overwrite=True)

    async def read(self, key: str) -> bytes | None:
        return await asyncio.to_thread(self.read_bytes, key)

    async def delete(self, key: str) -> None:
        from azure.core.exceptions import ResourceNotFoundError

        def _delete() -> None:
            try:
                self._c().delete_blob(_normalize(key))
            except ResourceNotFoundError:
                pass

        await asyncio.to_thread(_delete)

    async def list(self, query: str = "") -> builtins.list[str]:
        prefix = re.sub(r"/+", "/", query).lstrip("/")
        names = await asyncio.to_thread(
            lambda: [b.name for b in self._c().list_blobs(name_starts_with=prefix or None)]
        )
        return sorted(names)

    async def search(self, query: Any) -> builtins.list[Any]:
        from strands.storage.search.keyword import KeywordSearchStrategy

        return await KeywordSearchStrategy().search(self, query)  # type: ignore[arg-type]


__all__ = ["ACCOUNT_URL", "CONNECTION_STRING", "AzureBlobStorage", "container_client"]
