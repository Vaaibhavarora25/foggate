"""Single-table DynamoDB and SQLite state store with fenced CAT transition locking."""

from __future__ import annotations

import json
import sqlite3
import statistics
import tempfile
import threading
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal
from pathlib import Path
from typing import Any


class FogStoreError(Exception):
    """Base store exception."""


class DuplicateWatchError(FogStoreError):
    """Raised on duplicate passenger watch idempotency key."""

    def __init__(self, existing_watch_id: str) -> None:
        super().__init__(f"Duplicate idempotency_key mapped to watch {existing_watch_id}")
        self.existing_watch_id = existing_watch_id


class TransitionConflictError(FogStoreError):
    """Raised when a concurrent ingest tries to double-trigger the same CAT transition epoch."""


def _to_dynamo(value: Any) -> Any:
    if isinstance(value, float):
        return Decimal(str(value))
    if isinstance(value, dict):
        return {k: _to_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_dynamo(v) for v in value]
    return value


def _from_dynamo(value: Any) -> Any:
    if isinstance(value, Decimal):
        return int(value) if value % 1 == 0 else float(value)
    if isinstance(value, dict):
        return {k: _from_dynamo(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_from_dynamo(v) for v in value]
    return value


class LocalFogStore:
    """Thread-safe SQLite store mirroring DynamoDB conditional transition and watch locks."""

    def __init__(self, db_path: str = ":memory:") -> None:
        self._conn = sqlite3.connect(db_path, check_same_thread=False, isolation_level=None)
        self._lock = threading.Lock()
        with self._lock:
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS airports ("
                "icao TEXT PRIMARY KEY, state_epoch INTEGER NOT NULL, payload TEXT NOT NULL)"
            )
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS history ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT, icao TEXT NOT NULL, captured_at INTEGER NOT NULL, payload TEXT NOT NULL)"
            )
            self._conn.execute(
                "CREATE TABLE IF NOT EXISTS watches ("
                "watch_id TEXT PRIMARY KEY, idempotency_key TEXT UNIQUE NOT NULL, icao TEXT NOT NULL, payload TEXT NOT NULL)"
            )

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def record_snapshot(
        self, snapshot: dict[str, Any], force_transition: bool = False
    ) -> tuple[dict[str, Any], bool, str]:
        """Persist snapshot delta and atomically detect whether a CAT category shift occurred."""
        icao = snapshot["icao"]
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT state_epoch, payload FROM airports WHERE icao = ?", (icao,)
                ).fetchone()
                prev_epoch = int(row[0]) if row else 0
                prev_cat = json.loads(row[1]).get("cat_category", "NONE") if row else "NONE"
                new_cat = snapshot["cat_category"]
                transitioned = force_transition or (prev_cat != new_cat and (prev_epoch > 0 or snapshot["cat_severity"] >= 2 or force_transition))
                next_epoch = prev_epoch + 1

                stored = dict(snapshot)
                stored["state_epoch"] = next_epoch
                stored["prev_cat"] = prev_cat
                stored["transitioned"] = bool(transitioned)

                self._conn.execute(
                    "INSERT INTO airports (icao, state_epoch, payload) VALUES (?, ?, ?) "
                    "ON CONFLICT(icao) DO UPDATE SET state_epoch = excluded.state_epoch, payload = excluded.payload",
                    (icao, next_epoch, json.dumps(stored)),
                )
                delta = {
                    "captured_at": stored["captured_at"],
                    "captured_iso": stored["captured_iso"],
                    "cat_category": new_cat,
                    "effective_rvr_m": stored["effective_rvr_m"],
                    "mode": stored["mode"],
                    "raw_metar": stored["raw_metar"],
                }
                self._conn.execute(
                    "INSERT INTO history (icao, captured_at, payload) VALUES (?, ?, ?)",
                    (icao, int(stored["captured_at"]), json.dumps(delta)),
                )
                self._conn.execute("COMMIT")
                return stored, bool(transitioned), prev_cat
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def claim_transition_lock(self, icao: str, expected_epoch: int) -> dict[str, Any]:
        """Single-winner fenced transition claim for concurrency verification."""
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute(
                    "SELECT state_epoch, payload FROM airports WHERE icao = ?", (icao,)
                ).fetchone()
                if not row or int(row[0]) != int(expected_epoch):
                    raise TransitionConflictError(f"Expected epoch {expected_epoch}, saw {row[0] if row else None}")
                data = json.loads(row[1])
                next_epoch = expected_epoch + 1
                data["state_epoch"] = next_epoch
                data["transition_claimed_at"] = int(time.time())
                self._conn.execute(
                    "UPDATE airports SET state_epoch = ?, payload = ? WHERE icao = ?",
                    (next_epoch, json.dumps(data), icao),
                )
                self._conn.execute("COMMIT")
                return data
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def attach_briefing(self, icao: str, polly_key: str, sfn_execution_arn: str) -> dict[str, Any]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                row = self._conn.execute("SELECT payload FROM airports WHERE icao = ?", (icao,)).fetchone()
                if not row:
                    raise FogStoreError(f"Airport {icao} missing")
                data = json.loads(row[0])
                if polly_key:
                    data["polly_key"] = polly_key
                if sfn_execution_arn:
                    data["sfn_execution_arn"] = sfn_execution_arn
                self._conn.execute("UPDATE airports SET payload = ? WHERE icao = ?", (json.dumps(data), icao))
                self._conn.execute("COMMIT")
                return data
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def get_airport(self, icao: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute("SELECT payload FROM airports WHERE icao = ?", (icao,)).fetchone()
            if not row:
                return None
            data = json.loads(row[0])
            hist = self._conn.execute(
                "SELECT payload FROM history WHERE icao = ? ORDER BY id DESC LIMIT 12", (icao,)
            ).fetchall()
            data["history"] = [json.loads(h[0]) for h in hist]
            return data

    def list_airports(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT payload FROM airports").fetchall()
        items = [json.loads(r[0]) for r in rows]
        items.sort(key=lambda x: (-int(x.get("cat_severity", 0)), x.get("icao", "")))
        return items

    def create_watch(
        self,
        icao: str,
        flight_number: str,
        aircraft_tier: str,
        passenger_contact: str,
        idempotency_key: str,
        dest_icao: str = "",
        travel_mode: str = "flights",
    ) -> dict[str, Any]:
        watch_id = f"wch-{uuid.uuid4().hex[:10]}"
        watch = {
            "watch_id": watch_id,
            "icao": icao,
            "dest_icao": dest_icao.upper().strip(),
            "travel_mode": "trains" if str(travel_mode).lower().startswith("train") else "flights",
            "flight_number": flight_number.upper().strip(),
            "aircraft_tier": aircraft_tier,
            "passenger_contact": passenger_contact.strip(),
            "idempotency_key": idempotency_key,
            "status": "ARMED",
            "alerts_sent": 0,
            "created_at": int(time.time()),
        }
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                dup = self._conn.execute(
                    "SELECT watch_id FROM watches WHERE idempotency_key = ?", (idempotency_key,)
                ).fetchone()
                if dup:
                    self._conn.execute("ROLLBACK")
                    raise DuplicateWatchError(str(dup[0]))
                self._conn.execute(
                    "INSERT INTO watches (watch_id, idempotency_key, icao, payload) VALUES (?, ?, ?, ?)",
                    (watch_id, idempotency_key, icao, json.dumps(watch)),
                )
                self._conn.execute("COMMIT")
                return watch
            except Exception:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def list_watches(self, icao: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute("SELECT payload FROM watches").fetchall()
        items = [json.loads(r[0]) for r in rows]
        if icao:
            target = icao.upper().strip()
            items = [
                x
                for x in items
                if x.get("icao") == target or x.get("dest_icao") == target
            ]
        items.sort(key=lambda x: int(x.get("created_at", 0)), reverse=True)
        return items

    def mark_watch_alerted(self, watch_id: str) -> None:
        with self._lock:
            row = self._conn.execute("SELECT payload FROM watches WHERE watch_id = ?", (watch_id,)).fetchone()
            if row:
                data = json.loads(row[0])
                data["alerts_sent"] = int(data.get("alerts_sent", 0)) + 1
                data["status"] = "ALERTED"
                self._conn.execute("UPDATE watches SET payload = ? WHERE watch_id = ?", (json.dumps(data), watch_id))


class DynamoDBFogStore:
    """Single-table DynamoDB store using TransactWriteItems and conditional epoch fencing."""

    def __init__(self, table_name: str, region_name: str = "ap-southeast-2") -> None:
        import boto3
        from botocore.exceptions import ClientError

        self._ClientError = ClientError
        self._table_name = table_name
        self._ddb = boto3.resource("dynamodb", region_name=region_name)
        self._client = boto3.client("dynamodb", region_name=region_name)
        self._table = self._ddb.Table(table_name)

    def record_snapshot(
        self, snapshot: dict[str, Any], force_transition: bool = False
    ) -> tuple[dict[str, Any], bool, str]:
        icao = snapshot["icao"]
        existing = self._table.get_item(Key={"pk": f"AIRPORT#{icao}", "sk": "LATEST"}).get("Item")
        prev_epoch = int(existing.get("state_epoch", 0)) if existing else 0
        prev_cat = str(existing.get("cat_category", "NONE")) if existing else "NONE"
        new_cat = str(snapshot["cat_category"])
        transitioned = force_transition or (
            prev_cat != new_cat and (prev_epoch > 0 or int(snapshot["cat_severity"]) >= 2)
        )
        next_epoch = prev_epoch + 1

        stored = dict(snapshot)
        stored["state_epoch"] = next_epoch
        stored["prev_cat"] = prev_cat
        stored["transitioned"] = bool(transitioned)

        latest_item = _to_dynamo(dict(stored))
        latest_item["pk"] = f"AIRPORT#{icao}"
        latest_item["sk"] = "LATEST"

        hist_item = _to_dynamo(
            {
                "pk": f"AIRPORT#{icao}",
                "sk": f"TS#{stored['captured_at']}#{uuid.uuid4().hex[:6]}",
                "captured_at": stored["captured_at"],
                "captured_iso": stored["captured_iso"],
                "cat_category": new_cat,
                "effective_rvr_m": stored["effective_rvr_m"],
                "mode": stored["mode"],
                "raw_metar": stored["raw_metar"],
                "ttl_epoch": int(time.time()) + 7 * 86400,
            }
        )

        cond = "attribute_not_exists(pk)" if prev_epoch == 0 else "state_epoch = :pe"
        vals = {} if prev_epoch == 0 else {":pe": prev_epoch}
        try:
            kwargs: dict[str, Any] = {"Item": latest_item, "ConditionExpression": cond}
            if vals:
                kwargs["ExpressionAttributeValues"] = _to_dynamo(vals)
            self._table.put_item(**kwargs)
            self._table.put_item(Item=hist_item)
            return stored, bool(transitioned), prev_cat
        except self._ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise TransitionConflictError(f"Concurrent snapshot write rejected for {icao}") from exc
            raise

    def claim_transition_lock(self, icao: str, expected_epoch: int) -> dict[str, Any]:
        try:
            resp = self._table.update_item(
                Key={"pk": f"AIRPORT#{icao}", "sk": "LATEST"},
                UpdateExpression="SET state_epoch = :ne, transition_claimed_at = :ts",
                ConditionExpression="state_epoch = :ee",
                ExpressionAttributeValues={":ne": expected_epoch + 1, ":ts": int(time.time()), ":ee": expected_epoch},
                ReturnValues="ALL_NEW",
            )
            out = _from_dynamo(resp["Attributes"])
            out.pop("pk", None)
            out.pop("sk", None)
            return out
        except self._ClientError as exc:
            if exc.response.get("Error", {}).get("Code") == "ConditionalCheckFailedException":
                raise TransitionConflictError(f"Fenced out for {icao} epoch {expected_epoch}") from exc
            raise

    def attach_briefing(self, icao: str, polly_key: str, sfn_execution_arn: str) -> dict[str, Any]:
        expr_parts = []
        vals: dict[str, Any] = {}
        if polly_key:
            expr_parts.append("polly_key = :pk")
            vals[":pk"] = polly_key
        if sfn_execution_arn:
            expr_parts.append("sfn_execution_arn = :arn")
            vals[":arn"] = sfn_execution_arn
        if not expr_parts:
            return self.get_airport(icao) or {}
        resp = self._table.update_item(
            Key={"pk": f"AIRPORT#{icao}", "sk": "LATEST"},
            UpdateExpression="SET " + ", ".join(expr_parts),
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeValues=_to_dynamo(vals),
            ReturnValues="ALL_NEW",
        )
        out = _from_dynamo(resp["Attributes"])
        out.pop("pk", None)
        out.pop("sk", None)
        return out

    def get_airport(self, icao: str) -> dict[str, Any] | None:
        item = self._table.get_item(Key={"pk": f"AIRPORT#{icao}", "sk": "LATEST"}).get("Item")
        if not item:
            return None
        data = _from_dynamo(item)
        data.pop("pk", None)
        data.pop("sk", None)
        from boto3.dynamodb.conditions import Key

        hist_resp = self._table.query(
            KeyConditionExpression=Key("pk").eq(f"AIRPORT#{icao}") & Key("sk").begins_with("TS#"),
            ScanIndexForward=False,
            Limit=12,
        )
        hist_items = []
        for h in hist_resp.get("Items", []):
            ch = _from_dynamo(h)
            ch.pop("pk", None)
            ch.pop("sk", None)
            hist_items.append(ch)
        data["history"] = hist_items
        return data

    def list_airports(self) -> list[dict[str, Any]]:
        raw_items: list[dict[str, Any]] = []
        scan_kwargs: dict[str, Any] = {
            "FilterExpression": "begins_with(pk, :p) AND sk = :l",
            "ExpressionAttributeValues": {":p": "AIRPORT#", ":l": "LATEST"},
        }
        while True:
            resp = self._table.scan(**scan_kwargs)
            raw_items.extend(resp.get("Items", []))
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key
        items = [_from_dynamo(x) for x in raw_items]
        for x in items:
            x.pop("pk", None)
            x.pop("sk", None)
        items.sort(key=lambda x: (-int(x.get("cat_severity", 0)), x.get("icao", "")))
        return items

    def create_watch(
        self,
        icao: str,
        flight_number: str,
        aircraft_tier: str,
        passenger_contact: str,
        idempotency_key: str,
        dest_icao: str = "",
        travel_mode: str = "flights",
    ) -> dict[str, Any]:
        from boto3.dynamodb.types import TypeSerializer

        ser = TypeSerializer()
        watch_id = f"wch-{uuid.uuid4().hex[:10]}"
        now_s = int(time.time())
        watch = {
            "watch_id": watch_id,
            "icao": icao,
            "dest_icao": dest_icao.upper().strip(),
            "travel_mode": "trains" if str(travel_mode).lower().startswith("train") else "flights",
            "flight_number": flight_number.upper().strip(),
            "aircraft_tier": aircraft_tier,
            "passenger_contact": passenger_contact.strip(),
            "idempotency_key": idempotency_key,
            "status": "ARMED",
            "alerts_sent": 0,
            "created_at": now_s,
        }
        w_item = _to_dynamo(dict(watch))
        w_item["pk"] = f"WATCH#{watch_id}"
        w_item["sk"] = "META"
        idem_item = _to_dynamo(
            {"pk": f"IDEMP#{idempotency_key}", "sk": "LOCK", "watch_id": watch_id, "created_at": now_s}
        )
        try:
            self._client.transact_write_items(
                TransactItems=[
                    {
                        "Put": {
                            "TableName": self._table_name,
                            "Item": {k: ser.serialize(v) for k, v in w_item.items()},
                            "ConditionExpression": "attribute_not_exists(pk)",
                        }
                    },
                    {
                        "Put": {
                            "TableName": self._table_name,
                            "Item": {k: ser.serialize(v) for k, v in idem_item.items()},
                            "ConditionExpression": "attribute_not_exists(pk)",
                        }
                    },
                ]
            )
            return watch
        except self._ClientError as exc:
            code = exc.response.get("Error", {}).get("Code", "")
            if code in ("TransactionCanceledException", "ConditionalCheckFailedException"):
                for attempt in range(3):
                    existing = self._table.get_item(
                        Key={"pk": f"IDEMP#{idempotency_key}", "sk": "LOCK"},
                        ConsistentRead=True,
                    ).get("Item")
                    if existing:
                        raise DuplicateWatchError(str(existing["watch_id"])) from exc
                    if attempt < 2:
                        time.sleep(0.03)
                raise FogStoreError("Watch write conflict") from exc
            raise

    def list_watches(self, icao: str | None = None) -> list[dict[str, Any]]:
        raw_items: list[dict[str, Any]] = []
        scan_kwargs: dict[str, Any] = {
            "FilterExpression": "begins_with(pk, :p) AND sk = :m",
            "ExpressionAttributeValues": {":p": "WATCH#", ":m": "META"},
        }
        while True:
            resp = self._table.scan(**scan_kwargs)
            raw_items.extend(resp.get("Items", []))
            last_key = resp.get("LastEvaluatedKey")
            if not last_key:
                break
            scan_kwargs["ExclusiveStartKey"] = last_key
        items = [_from_dynamo(x) for x in raw_items]
        for x in items:
            x.pop("pk", None)
            x.pop("sk", None)
        if icao:
            target = icao.upper().strip()
            items = [
                x
                for x in items
                if x.get("icao") == target or x.get("dest_icao") == target
            ]
        items.sort(key=lambda x: int(x.get("created_at", 0)), reverse=True)
        return items

    def mark_watch_alerted(self, watch_id: str) -> None:
        self._table.update_item(
            Key={"pk": f"WATCH#{watch_id}", "sk": "META"},
            UpdateExpression="SET #st = :al, alerts_sent = if_not_exists(alerts_sent, :z) + :one",
            ConditionExpression="attribute_exists(pk)",
            ExpressionAttributeNames={"#st": "status"},
            ExpressionAttributeValues={":al": "ALERTED", ":z": 0, ":one": 1},
        )


def run_concurrency_race(workers: int = 50) -> dict[str, Any]:
    """Race concurrent threads against fenced state_epoch and watch idempotency locks."""
    n = max(2, min(int(workers), 100))
    now_s = int(time.time())
    with tempfile.TemporaryDirectory() as tmp:
        db_path = str(Path(tmp) / "foggate_bench.sqlite")
        store = LocalFogStore(db_path)
        seed_snap = {
            "icao": "VIDP",
            "iata": "DEL",
            "city": "Delhi",
            "captured_at": now_s,
            "captured_iso": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(now_s)),
            "cat_category": "CAT_IIIB",
            "cat_severity": 4,
            "effective_rvr_m": 50,
            "mode": "replay",
            "raw_metar": "VIDP 140130Z 00000KT 0050 R28/0050N FG VV/// 04/04 Q1018",
        }
        store.record_snapshot(seed_snap)  # Sets state_epoch = 1

        barrier = threading.Barrier(n)
        lock_outcomes: list[str] = []
        watch_outcomes: list[str] = []
        latencies_ms: list[float] = []
        mtx = threading.Lock()

        def worker(_idx: int) -> None:
            barrier.wait()
            t0 = time.perf_counter()
            try:
                store.claim_transition_lock("VIDP", expected_epoch=1)
                lo = "winner"
            except TransitionConflictError:
                lo = "fenced"

            try:
                store.create_watch(
                    "VIDP",
                    "6E-204",
                    "CAT3B_JET",
                    "bench@example.com",
                    "bench-shared-idem",
                )
                wo = "winner"
            except DuplicateWatchError:
                wo = "duplicate"

            dt = (time.perf_counter() - t0) * 1000.0
            with mtx:
                lock_outcomes.append(lo)
                watch_outcomes.append(wo)
                latencies_ms.append(dt)

        with ThreadPoolExecutor(max_workers=n) as pool:
            list(pool.map(worker, range(n)))

        store.close()
        tw = lock_outcomes.count("winner")
        tf = lock_outcomes.count("fenced")
        ww = watch_outcomes.count("winner")
        wd = watch_outcomes.count("duplicate")
        assert tw == 1 and tf == n - 1
        assert ww == 1 and wd == n - 1

        return {
            "workers": n,
            "transition_winners": tw,
            "transition_fenced": tf,
            "watch_winners": ww,
            "watch_duplicates_blocked": wd,
            "p50_ms": round(statistics.median(latencies_ms), 2),
            "p95_ms": round(sorted(latencies_ms)[max(0, int(0.95 * len(latencies_ms)) - 1)], 2),
            "passed": True,
        }
