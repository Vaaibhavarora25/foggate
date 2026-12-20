"""End-to-end verification of FogGate DynamoDB, SQS (+DLQ), and S3 against LocalStack.

Run with LocalStack up on http://localhost:4566 (or set AWS_ENDPOINT_URL):
    python scripts/verify_localstack.py
"""

from __future__ import annotations

import json
import os
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))


def _ensure_table(ddb_client: Any, table_name: str) -> None:
    existing = set(ddb_client.list_tables().get("TableNames", []))
    if table_name in existing:
        return
    ddb_client.create_table(
        TableName=table_name,
        BillingMode="PAY_PER_REQUEST",
        AttributeDefinitions=[
            {"AttributeName": "pk", "AttributeType": "S"},
            {"AttributeName": "sk", "AttributeType": "S"},
        ],
        KeySchema=[
            {"AttributeName": "pk", "KeyType": "HASH"},
            {"AttributeName": "sk", "KeyType": "RANGE"},
        ],
    )
    waiter = ddb_client.get_waiter("table_exists")
    waiter.wait(TableName=table_name)


def _ensure_queue_pair(sqs_client: Any, main_name: str, dlq_name: str) -> tuple[str, str]:
    dlq_url = sqs_client.create_queue(
        QueueName=dlq_name,
        Attributes={"MessageRetentionPeriod": "604800"},
    )["QueueUrl"]
    dlq_arn = sqs_client.get_queue_attributes(
        QueueUrl=dlq_url,
        AttributeNames=["QueueArn"],
    )["Attributes"]["QueueArn"]
    main_url = sqs_client.create_queue(
        QueueName=main_name,
        Attributes={
            "RedrivePolicy": json.dumps({"deadLetterTargetArn": dlq_arn, "maxReceiveCount": "3"}),
        },
    )["QueueUrl"]
    return main_url, dlq_url


def _ensure_bucket(s3_client: Any, bucket_name: str, region: str) -> None:
    buckets = {b["Name"] for b in s3_client.list_buckets().get("Buckets", [])}
    if bucket_name in buckets:
        return
    if region == "us-east-1":
        s3_client.create_bucket(Bucket=bucket_name)
    else:
        s3_client.create_bucket(
            Bucket=bucket_name,
            CreateBucketConfiguration={"LocationConstraint": region},
        )


def run_localstack_verification(workers: int = 20) -> dict[str, Any]:
    endpoint_url = os.environ.get("AWS_ENDPOINT_URL", "http://localhost:4566")
    region = os.environ.get("FOGGATE_AWS_REGION", os.environ.get("AWS_REGION", "ap-southeast-2"))
    table_name = os.environ.get("FOGGATE_TABLE", "foggate-state")
    bucket_name = os.environ.get("FOGGATE_BUCKET", "foggate-briefings")

    os.environ["AWS_ENDPOINT_URL"] = endpoint_url
    os.environ.setdefault("AWS_ACCESS_KEY_ID", "test")
    os.environ.setdefault("AWS_SECRET_ACCESS_KEY", "test")
    os.environ["AWS_REGION"] = region

    import boto3

    from foggate.feeds import build_historical_replay_snapshot
    from foggate.store import DuplicateWatchError, DynamoDBFogStore, TransitionConflictError

    ddb = boto3.client("dynamodb", region_name=region, endpoint_url=endpoint_url)
    sqs = boto3.client("sqs", region_name=region, endpoint_url=endpoint_url)
    s3 = boto3.client("s3", region_name=region, endpoint_url=endpoint_url)

    _ensure_table(ddb, table_name)
    ingest_url, ingest_dlq = _ensure_queue_pair(sqs, "foggate-ingest-queue", "foggate-ingest-dlq")
    alert_url, alert_dlq = _ensure_queue_pair(sqs, "foggate-alert-queue", "foggate-alert-dlq")
    _ensure_bucket(s3, bucket_name, region)

    store = DynamoDBFogStore(table_name=table_name, region_name=region)

    # Seed VIDP snapshot (unique epoch check)
    seed_snap = build_historical_replay_snapshot("VIDP")
    seeded, _, _ = store.record_snapshot(seed_snap, force_transition=True)
    expected_epoch = int(seeded["state_epoch"])

    # 1. Real DynamoDB ConditionExpression race on state_epoch
    barrier_tx = threading.Barrier(workers)
    tx_winners = 0
    tx_fenced = 0

    def _claim(_: int) -> bool:
        barrier_tx.wait()
        try:
            store.claim_transition_lock("VIDP", expected_epoch)
            return True
        except TransitionConflictError:
            return False

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fut in as_completed([pool.submit(_claim, i) for i in range(workers)]):
            if fut.result():
                tx_winners += 1
            else:
                tx_fenced += 1

    # 2. Real DynamoDB TransactWriteItems idempotency race
    idemp_key = f"localstack-race-{int(time.time() * 1000)}"
    barrier_w = threading.Barrier(workers)
    watch_winners = 0
    watch_dups = 0

    def _create_watch(_: int) -> bool:
        barrier_w.wait()
        try:
            store.create_watch(
                icao="VIDP",
                dest_icao="VISR",
                flight_number="6E-204",
                aircraft_tier="CAT3B_JET",
                passenger_contact="ntfy:foggate-localstack",
                idempotency_key=idemp_key,
                travel_mode="flights",
            )
            return True
        except DuplicateWatchError:
            return False

    with ThreadPoolExecutor(max_workers=workers) as pool:
        for fut in as_completed([pool.submit(_create_watch, i) for i in range(workers)]):
            if fut.result():
                watch_winners += 1
            else:
                watch_dups += 1

    # 3. Real SQS alert enqueue + receive round-trip
    test_payload = {
        "icao": "VIDP",
        "dest_icao": "VISR",
        "effective_rvr_m": 50,
        "cat_category": "CAT_IIIB",
        "flight_number": "6E-204",
    }
    sqs.send_message(QueueUrl=alert_url, MessageBody=json.dumps(test_payload))
    received = sqs.receive_message(QueueUrl=alert_url, MaxNumberOfMessages=1, WaitTimeSeconds=2)
    messages = received.get("Messages", [])
    sqs_ok = len(messages) == 1
    if messages:
        sqs.delete_message(QueueUrl=alert_url, ReceiptHandle=messages[0]["ReceiptHandle"])

    # 4. S3 bucket smoke test
    s3_key = "briefings/VIDP/localstack-smoke.txt"
    s3.put_object(Bucket=bucket_name, Key=s3_key, Body=b"foggate-ok", ContentType="text/plain")
    s3_obj = s3.get_object(Bucket=bucket_name, Key=s3_key)
    s3_ok = s3_obj["Body"].read() == b"foggate-ok"

    result = {
        "endpoint_url": endpoint_url,
        "region": region,
        "table": table_name,
        "queues": {
            "ingest": ingest_url,
            "ingest_dlq": ingest_dlq,
            "alert": alert_url,
            "alert_dlq": alert_dlq,
            "roundtrip_ok": sqs_ok,
        },
        "s3": {"bucket": bucket_name, "roundtrip_ok": s3_ok},
        "dynamodb_race": {
            "workers": workers,
            "transition_winners": tx_winners,
            "transition_fenced": tx_fenced,
            "watch_winners": watch_winners,
            "watch_duplicates_blocked": watch_dups,
        },
        "passed": (
            tx_winners == 1
            and tx_fenced == workers - 1
            and watch_winners == 1
            and watch_dups == workers - 1
            and sqs_ok
            and s3_ok
        ),
    }
    return result


if __name__ == "__main__":
    summary = run_localstack_verification()
    print(json.dumps(summary, indent=2))
    sys.exit(0 if summary["passed"] else 1)
