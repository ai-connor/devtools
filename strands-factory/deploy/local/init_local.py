"""Create the DynamoDB tables (if used) and the S3 bucket the local stack needs (idempotent).

Keys and index names mirror ``infra/stacks/data_stack.py``; ``tests/platform/test_local_schema.py``
keeps the two in step.
"""

from __future__ import annotations

import os
import sys

import boto3
from botocore.exceptions import ClientError

S = "S"

#: table env var -> (default name, hash key, sort key, {index: (hash, sort)})
TABLES: dict[str, tuple[str, str, str | None, dict[str, tuple[str, str | None]]]] = {
    "STRANDLY_RUN_LEDGER_TABLE": ("strandly-run-ledger", "task_id", None, {"recent": ("gsi_pk", "started_at")}),
    "STRANDLY_WORK_PRODUCT_TABLE": (
        "strandly-work-products", "work_product_id", None,
        {"by_status": ("status", "updated_at"), "by_session": ("session_id", "created_at")},
    ),
    "STRANDLY_DEDUP_TABLE": ("strandly-dedup", "thread_id", None, {}),
    "STRANDLY_MENTION_LOG_TABLE": ("strandly-mention-log", "mention_id", None, {"recent": ("gsi_pk", "seen_at")}),
    "STRANDLY_PEOPLE_TABLE": (
        "strandly-people", "person_id", None,
        {"by_github": ("github_login", None), "by_slack": ("slack_user_id", None), "by_cognito": ("cognito_sub", None)},
    ),
    # The scheduled jobs and their revisions (``ops/schedules/store.py``).
    "STRANDLY_SCHEDULES_TABLE": ("strandly-schedules", "id", "sk", {}),
}


def _attrs(*names: str | None) -> list[dict[str, str]]:
    return [{"AttributeName": n, "AttributeType": S} for n in dict.fromkeys(n for n in names if n)]


def _key(hash_key: str, sort_key: str | None) -> list[dict[str, str]]:
    keys = [{"AttributeName": hash_key, "KeyType": "HASH"}]
    if sort_key:
        keys.append({"AttributeName": sort_key, "KeyType": "RANGE"})
    return keys


def ensure_tables(client) -> list[str]:
    created = []
    for env, (default, hash_key, sort_key, indexes) in TABLES.items():
        name = os.environ.get(env, default)
        names = [hash_key, sort_key] + [a for pair in indexes.values() for a in pair]
        kwargs = dict(
            TableName=name,
            BillingMode="PAY_PER_REQUEST",
            AttributeDefinitions=_attrs(*names),
            KeySchema=_key(hash_key, sort_key),
        )
        if indexes:
            kwargs["GlobalSecondaryIndexes"] = [
                {"IndexName": i, "KeySchema": _key(*pair), "Projection": {"ProjectionType": "ALL"}}
                for i, pair in indexes.items()
            ]
        try:
            client.create_table(**kwargs)
            created.append(name)
        except ClientError as e:
            if e.response["Error"]["Code"] != "ResourceInUseException":
                raise
    return created


def ensure_bucket(client, bucket: str) -> None:
    try:
        client.create_bucket(Bucket=bucket)
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            raise


def main() -> int:
    region = os.environ.get("AWS_REGION", "us-east-1")
    # Document tables live in FerretDB (collections and indexes are created on first use); only the
    # DynamoDB backend needs its tables made here.
    created = [] if os.environ.get("STRANDLY_TABLE_BACKEND") == "mongo" else ensure_tables(boto3.client("dynamodb", region_name=region))
    ensure_bucket(boto3.client("s3", region_name=region), os.environ.get("STRANDLY_SESSION_BUCKET", "strandly-sessions"))
    print("tables created:", ", ".join(created) or "none (already present or not needed)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
