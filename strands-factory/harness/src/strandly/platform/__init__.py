"""Platform selection: which cloud (or none) a process runs on.

``STRANDLY_PLATFORM`` is ``aws`` (the default; Bedrock AgentCore, S3, DynamoDB), ``local`` (Docker
Compose: DynamoDB Local + an S3 stand-in through the standard AWS endpoint overrides, an HTTP sandbox
container, a model API key) or ``azure`` (Container Apps, Blob Storage, Cosmos DB, Key Vault,
Azure OpenAI or any model string the harness accepts). Backends read this once; nothing else
should branch on a cloud name.
"""

from __future__ import annotations

import os

PLATFORM_ENV = "STRANDLY_PLATFORM"
AWS, LOCAL, AZURE = "aws", "local", "azure"
PLATFORMS = (AWS, LOCAL, AZURE)


def platform_name(env: dict[str, str] | None = None) -> str:
    """The configured platform; unknown values raise so a typo never silently means AWS."""
    value = ((env if env is not None else os.environ).get(PLATFORM_ENV) or AWS).strip().lower()
    if value not in PLATFORMS:
        raise ValueError(f"{PLATFORM_ENV}={value!r}: expected one of {', '.join(PLATFORMS)}")
    return value


def is_aws(env: dict[str, str] | None = None) -> bool:
    return platform_name(env) == AWS


__all__ = ["AWS", "AZURE", "LOCAL", "PLATFORMS", "PLATFORM_ENV", "is_aws", "platform_name"]
