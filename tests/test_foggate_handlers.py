"""End-to-end mocked tests covering FogGate HTTP API, EventBridge, SQS, Step Functions, and Polly."""

from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from unittest.mock import patch

from foggate.aws_services import AwsServiceSuite, deliver_live_push
from foggate.feeds import build_historical_replay_snapshot
from foggate.handlers import (
    alert_consumer_handler,
    handle_api_request,
    handle_ingest_worker,
    ingest_scheduler_handler,
)
from foggate.store import LocalFogStore


class FakeFogSuite(AwsServiceSuite):
    def __init__(self) -> None:
        super().__init__(
            region_name="ap-southeast-2",
            bucket_name="fake-foggate-bucket",
            ingest_queue_url="https://sqs.ap-southeast-2.amazonaws.com/000/ingest",
            alert_queue_url="https://sqs.ap-southeast-2.amazonaws.com/000/alert",
            sfn_arn="",
        )
        self.enqueued_ingest: list[str] = []
        self.enqueued_alerts: list[dict] = []

    def synthesize_aditi_ssml_to_s3(self, icao: str, state_epoch: int, ssml_text: str) -> tuple[str, str]:
        assert "<speak>" in ssml_text
        key = f"briefings/{icao}/epoch-{state_epoch}.mp3"
        return key, f"https://example.invalid/{key}"

    def presign_audio_key(self, key: str) -> str:
        return f"https://example.invalid/{key}"

    def enqueue_ingest_airports(self, icaos: list[str]) -> list[str]:
        self.enqueued_ingest.extend(icaos)
        return [f"msg-{c}" for c in icaos]

    def enqueue_passenger_alert(self, payload: dict) -> str:
        self.enqueued_alerts.append(payload)
        return "alert-msg-001"


def _ev(method: str, path: str, body: dict | None = None, qs: dict | None = None) -> dict:
    return {
        "rawPath": path,
        "queryStringParameters": qs or {},
        "requestContext": {"http": {"method": method}},
        "body": json.dumps(body) if body is not None else None,
        "headers": {},
    }


def _fake_snaps(icaos: list[str], include_opensky: bool = True) -> list[dict]:
    out = []
    for code in icaos:
        s = build_historical_replay_snapshot(code)
        s["is_replay"] = False
        s["mode"] = "live"
        if code != "VIDP":
            s["cat_category"] = "NORMAL"
            s["cat_severity"] = 0
            s["effective_rvr_m"] = 2500
            for vkey in ("verdict_jet", "verdict_regional"):
                if isinstance(s.get(vkey), dict):
                    s[vkey] = {
                        **s[vkey],
                        "verdict": "ON_TIME",
                        "current_rvr_m": 2500,
                        "worst_taf_cat": "NORMAL",
                    }
        out.append(s)
    return out


def test_api_airports_watches_and_replay() -> None:
    store = LocalFogStore()
    suite = FakeFogSuite()

    home = handle_api_request(_ev("GET", "/"), store=store, aws_suite=suite)
    assert home["statusCode"] == 200 and "FogGate" in home["body"]

    health = handle_api_request(_ev("GET", "/api/health"), store=store, aws_suite=suite)
    assert health["statusCode"] == 200
    assert json.loads(health["body"])["polly_voice"] == "Aditi"

    airports = handle_api_request(
        _ev("GET", "/api/airports"), store=store, aws_suite=suite, snapshots_fn=_fake_snaps
    )
    assert airports["statusCode"] == 200
    assert len(json.loads(airports["body"])["airports"]) == 6

    w1 = handle_api_request(
        _ev(
            "POST",
            "/api/watches",
            {
                "icao": "VIDP",
                "flight_number": "6E-204",
                "aircraft_tier": "CAT1_REGIONAL",
                "passenger_contact": "vaaibhav@example.com",
                "idempotency_key": "idem-watch-01",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert w1["statusCode"] == 201

    w_dup = handle_api_request(
        _ev("POST", "/api/watches", {"icao": "VIDP", "idempotency_key": "idem-watch-01"}),
        store=store,
        aws_suite=suite,
    )
    assert w_dup["statusCode"] == 409

    replay = handle_api_request(
        _ev("POST", "/api/replay", {"icao": "VIDP"}),
        store=store,
        aws_suite=suite,
    )
    assert replay["statusCode"] == 200
    rb = json.loads(replay["body"])
    assert rb["is_replay"] is True
    assert rb["polly_url"].endswith(".mp3")
    assert len(suite.enqueued_alerts) == 1
    assert suite.enqueued_alerts[0]["flight_number"] == "6E-204"


def test_eventbridge_ingest_and_alert_consumer() -> None:
    store = LocalFogStore()
    suite = FakeFogSuite()

    sched = ingest_scheduler_handler({}, None, aws_suite=suite)
    assert sched["enqueued"] == 6

    worker = handle_ingest_worker(
        {
            "Records": [
                {"messageId": "m1", "body": json.dumps({"icao": "VIDP"})},
                {"messageId": "m2", "body": "bad-json"},
            ]
        },
        store=store,
        aws_suite=suite,
        snapshots_fn=_fake_snaps,
    )
    assert worker["processed"] == 1
    assert worker["batchItemFailures"] == [{"itemIdentifier": "m2"}]

    ac = alert_consumer_handler(
        {
            "Records": [
                {"messageId": "a1", "body": json.dumps({"watch_id": "w1", "icao": "VIDP"})},
                {"messageId": "a2", "body": "invalid"},
            ]
        },
        None,
    )
    assert ac["processed"] == 1
    assert ac["batchItemFailures"] == [{"itemIdentifier": "a2"}]


def test_route_endpoint_and_corridor_watch_dispatch() -> None:
    store = LocalFogStore()
    suite = FakeFogSuite()

    bad = handle_api_request(
        _ev("GET", "/api/route", qs={"origin": "VIDP", "dest": "XXXX"}),
        store=store,
        aws_suite=suite,
        snapshots_fn=_fake_snaps,
    )
    assert bad["statusCode"] == 400

    ok = handle_api_request(
        _ev("GET", "/api/route", qs={"origin": "VIJP", "dest": "VIDP", "tier": "CAT1_REGIONAL"}),
        store=store,
        aws_suite=suite,
        snapshots_fn=_fake_snaps,
    )
    assert ok["statusCode"] == 200
    rb = json.loads(ok["body"])
    assert rb["bottleneck"] == "DESTINATION"
    assert rb["bottleneck_icao"] == "VIDP"

    w = handle_api_request(
        _ev(
            "POST",
            "/api/watches",
            {
                "icao": "VIJP",
                "dest_icao": "VIDP",
                "flight_no": "AI-401",
                "contact": "ntfy:foggate-test-topic",
                "aircraft_type": "regional",
                "idempotency_key": "idem-corridor-1",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert w["statusCode"] == 201
    wb = json.loads(w["body"])
    assert wb["dest_icao"] == "VIDP"
    assert wb["flight_number"] == "AI-401"
    assert wb["aircraft_tier"] == "CAT1_REGIONAL"

    # Destination-side replay on VIDP must match & alert the VIJP->VIDP corridor watch
    replay = handle_api_request(
        _ev("POST", "/api/replay", {"icao": "VIDP"}),
        store=store,
        aws_suite=suite,
    )
    assert replay["statusCode"] == 200
    assert len(suite.enqueued_alerts) == 1
    assert suite.enqueued_alerts[0]["flight_number"] == "AI-401"
    assert suite.enqueued_alerts[0]["dest_icao"] == "VIDP"


def test_deliver_live_push_ntfy_and_fallbacks(monkeypatch) -> None:
    monkeypatch.delenv("FOGGATE_DISABLE_OUTBOUND_PUSH", raising=False)

    skip_res = deliver_live_push(
        {"passenger_contact": "flyer@example.com", "flight_number": "6E-204", "icao": "VIDP"}
    )
    assert skip_res["delivered"] is False
    assert skip_res["provider"] == "log_only"

    class _FakeResp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    with patch("urllib.request.urlopen", return_value=_FakeResp()) as mock_open:
        ok_res = deliver_live_push(
            {
                "passenger_contact": "ntfy:my_topic-1",
                "flight_number": "6E-204",
                "icao": "VIDP",
                "dest_icao": "VIAR",
                "cat_category": "CAT_IIIB",
                "effective_rvr_m": 50,
                "is_replay": True,
            }
        )
        assert ok_res["delivered"] is True
        assert ok_res["provider"] == "ntfy"
        assert ok_res["topic"] == "my_topic-1"
        called_req = mock_open.call_args[0][0]
        assert called_req.full_url == "https://ntfy.sh/my_topic-1"

    with patch("urllib.request.urlopen", side_effect=OSError("network down")):
        err_res = deliver_live_push(
            {
                "passenger_contact": "https://ntfy.sh/my-topic-2",
                "flight_number": "6E-204",
                "icao": "VIDP",
                "effective_rvr_m": 100,
            }
        )
        assert err_res["delivered"] is False
        assert err_res["provider"] == "ntfy"
        assert "network down" in err_res["reason"]


def test_concurrency_race_endpoint() -> None:
    store = LocalFogStore()
    suite = FakeFogSuite()
    resp = handle_api_request(
        _ev("POST", "/api/bench/race", {"workers": 50}),
        store=store,
        aws_suite=suite,
    )
    assert resp["statusCode"] == 200
    data = json.loads(resp["body"])
    assert data["workers"] == 50
    assert data["transition_winners"] == 1
    assert data["transition_fenced"] == 49
    assert data["watch_winners"] == 1
    assert data["watch_duplicates_blocked"] == 49
    assert data["passed"] is True


def test_rail_connection_endpoint() -> None:
    store = LocalFogStore()
    suite = FakeFogSuite()

    bad = handle_api_request(
        _ev("POST", "/api/rail/connection", {"origin": "XXXX"}),
        store=store,
        aws_suite=suite,
        snapshots_fn=_fake_snaps,
    )
    assert bad["statusCode"] == 400

    resp = handle_api_request(
        _ev(
            "POST",
            "/api/rail/connection",
            {"origin": "VIDP", "dest": "VILK", "layover_min": 45, "data_age_min": 30},
        ),
        store=store,
        aws_suite=suite,
        snapshots_fn=_fake_snaps,
    )
    assert resp["statusCode"] == 200
    body = json.loads(resp["body"])
    assert body["mode"] == "rail"
    assert body["station_code"] == "NDLS"
    assert body["dest_station_code"] == "LKO"
    assert body["connection_status"] == "LIKELY_MISSED"
    assert body["should_alert"] is True


def test_rail_watch_and_live_push_format(monkeypatch) -> None:
    monkeypatch.delenv("FOGGATE_DISABLE_OUTBOUND_PUSH", raising=False)
    store = LocalFogStore()
    suite = FakeFogSuite()

    w = handle_api_request(
        _ev(
            "POST",
            "/api/watches",
            {
                "icao": "VIDP",
                "dest_icao": "VILK",
                "travel_mode": "trains",
                "flight_number": "12004",
                "passenger_contact": "ntfy:rail-test",
                "idempotency_key": "idem-rail-watch-1",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert w["statusCode"] == 201
    wb = json.loads(w["body"])
    assert wb["travel_mode"] == "trains"

    class _FakeResp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    with patch("urllib.request.urlopen", return_value=_FakeResp()) as mock_open:
        res = deliver_live_push(
            {
                "travel_mode": "trains",
                "passenger_contact": "ntfy:rail-test",
                "flight_number": "12004",
                "icao": "VIDP",
                "dest_icao": "VILK",
                "effective_rvr_m": 120,
                "is_replay": True,
            }
        )
        assert res["delivered"] is True
        req = mock_open.call_args[0][0]
        assert "Rail Alert" in req.headers["Title"]
        assert "NDLS->LKO" in req.headers["Title"]
        assert b"50 km/h" in req.data


def test_rail_hubs_endpoint_and_ten_junctions(monkeypatch) -> None:
    from foggate import handlers
    from foggate.icao_parser import RAIL_HUBS

    expected = {"NDLS", "CNB", "PRYJ", "UMB", "LKO", "PNBE", "AGC", "ASR", "JP", "JAT"}
    assert set(RAIL_HUBS.keys()) == expected
    assert len(RAIL_HUBS) == 10

    def _fake_rail_snaps(codes=None, existing_airports=None):
        out = []
        for code in codes or list(RAIL_HUBS.keys()):
            m = RAIL_HUBS[code]
            out.append(
                {
                    "station_code": code,
                    "station_name": m["station_name"],
                    "short_label": m["short_label"],
                    "city": m["city"],
                    "icao": m["metar_icao"] or code,
                    "platforms": m["platforms"],
                    "platform_transfer_min": m["platform_transfer_min"],
                    "backup_services": list(m["backup_services"]),
                    "next_services": m["next_services"],
                    "effective_rvr_m": 600 if code == "CNB" else 1800,
                    "temp_c": 12.0,
                    "dew_c": 11.0,
                    "dew_point_spread_c": 1.0,
                    "wind_kt": 4,
                    "cat_category": "CAT_I" if code == "CNB" else "NORMAL",
                    "hourly_burnoff": [],
                    "data_source": "mock",
                }
            )
        return out

    monkeypatch.setattr(handlers, "assemble_rail_hub_snapshots", _fake_rail_snaps)
    handlers._clear_rail_cache()

    store = LocalFogStore()
    suite = FakeFogSuite()
    hubs_resp = handle_api_request(_ev("GET", "/api/rail/hubs"), store=store, aws_suite=suite)
    assert hubs_resp["statusCode"] == 200
    hubs_body = json.loads(hubs_resp["body"])
    assert hubs_body["count"] == 10
    assert len(hubs_body["rail_hubs"]) == 10

    conn_resp = handle_api_request(
        _ev(
            "POST",
            "/api/rail/connection",
            {"origin": "NDLS", "dest": "CNB", "layover_min": 45, "data_age_min": 75},
        ),
        store=store,
        aws_suite=suite,
    )
    assert conn_resp["statusCode"] == 200
    cb = json.loads(conn_resp["body"])
    assert cb["station_code"] == "NDLS"
    assert cb["transfer_station_code"] == "CNB"
    assert cb["platform_transfer_min"] == 14
    assert cb["platforms"] == 10
    assert cb["connection_status"] == "LIKELY_MISSED"
    assert len(cb["backup_services"]) == 2
    assert "12302 Howrah Rajdhani" in cb["advice"]
    assert cb["reference_stations_count"] == 10


def test_rail_watch_and_replay_dispatch(monkeypatch) -> None:
    from foggate import handlers

    monkeypatch.setattr(handlers, "assemble_rail_hub_snapshots", lambda codes=None, existing_airports=None: [])
    handlers._clear_rail_cache()

    store = LocalFogStore()
    suite = FakeFogSuite()

    w1 = handle_api_request(
        _ev(
            "POST",
            "/api/watches",
            {
                "icao": "NDLS",
                "dest_icao": "CNB",
                "travel_mode": "trains",
                "flight_number": "12302 -> 12418",
                "passenger_contact": "rail-fan@example.com",
                "idempotency_key": "idem-ndls-cnb-1",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert w1["statusCode"] == 201

    w2 = handle_api_request(
        _ev(
            "POST",
            "/api/watches",
            {
                "icao": "NDLS",
                "dest_icao": "CNB",
                "travel_mode": "trains",
                "flight_number": "12302 -> 12418",
                "passenger_contact": "rail-fan@example.com",
                "idempotency_key": "idem-ndls-cnb-1",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert w2["statusCode"] == 409

    replay = handle_api_request(
        _ev("POST", "/api/replay", {"icao": "VIDP"}),
        store=store,
        aws_suite=suite,
    )
    assert replay["statusCode"] == 200
    assert json.loads(replay["body"])["alerts_dispatched"] == 1
    assert suite.enqueued_alerts[0]["flight_number"] == "12302 -> 12418"
    assert suite.enqueued_alerts[0]["travel_mode"] == "trains"
    assert suite.enqueued_alerts[0]["dest_icao"] == "CNB"


def test_destination_replay_preserves_watch_origin_and_umb_push(monkeypatch) -> None:
    from foggate import handlers
    from foggate.icao_parser import evaluate_rail_connection

    monkeypatch.delenv("FOGGATE_DISABLE_OUTBOUND_PUSH", raising=False)
    monkeypatch.setattr(handlers, "assemble_rail_hub_snapshots", lambda codes=None, existing_airports=None: [])
    handlers._clear_rail_cache()

    store = LocalFogStore()
    suite = FakeFogSuite()
    w = handle_api_request(
        _ev(
            "POST",
            "/api/watches",
            {
                "icao": "CNB",
                "dest_icao": "NDLS",
                "travel_mode": "trains",
                "flight_number": "12302 -> 12004",
                "passenger_contact": "dest-rail@example.com",
                "idempotency_key": "idem-cnb-ndls-1",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert w["statusCode"] == 201

    replay = handle_api_request(_ev("POST", "/api/replay", {"icao": "VIDP"}), store=store, aws_suite=suite)
    assert replay["statusCode"] == 200
    assert suite.enqueued_alerts[0]["icao"] == "CNB"
    assert suite.enqueued_alerts[0]["dest_icao"] == "NDLS"
    assert suite.enqueued_alerts[0]["triggered_by"] == "VIDP"

    # Verify VICG maps to UMB (not stale CDG) and includes backup service note in fog
    class _FakeResp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    with patch("urllib.request.urlopen", return_value=_FakeResp()) as mock_open:
        push = deliver_live_push(
            {
                "travel_mode": "trains",
                "passenger_contact": "ntfy:umb-fog-test",
                "flight_number": "12012",
                "icao": "VIDP",
                "dest_icao": "VICG",
                "effective_rvr_m": 350,
            }
        )
        assert push["delivered"] is True
        req = mock_open.call_args[0][0]
        assert "NDLS->UMB" in req.headers["Title"]
        assert b"12012 Kalka Shatabdi" in req.data

    # Verify rail alert policy fields and fixed typo on safe verdict
    safe = evaluate_rail_connection(
        {"station_code": "NDLS", "effective_rvr_m": 2200},
        {"station_code": "CNB", "effective_rvr_m": 3000},
        scheduled_layover_min=45,
        data_age_min=5,
    )
    assert safe["alert_action"] == "HOLD_SILENT"
    assert safe["alert_confidence"] == "HIGH (LIVE FEED)"
    assert "max express speed." in safe["advice"]
    assert "Stay silent" in safe["alert_policy_summary"]


def test_dynamodb_list_scans_paginate_all_pages() -> None:
    from foggate.store import DynamoDBFogStore

    class _FakeTable:
        def __init__(self) -> None:
            self.calls = 0

        def scan(self, **kwargs):
            self.calls += 1
            if self.calls == 1:
                return {
                    "Items": [{"pk": "AIRPORT#VIDP", "sk": "LATEST", "icao": "VIDP", "cat_severity": 0}],
                    "LastEvaluatedKey": {"pk": "AIRPORT#VIDP", "sk": "LATEST"},
                }
            return {
                "Items": [{"pk": "AIRPORT#VICG", "sk": "LATEST", "icao": "VICG", "cat_severity": 2}],
            }

    store = DynamoDBFogStore.__new__(DynamoDBFogStore)
    store._table = _FakeTable()
    items = store.list_airports()
    assert store._table.calls == 2
    assert [x["icao"] for x in items] == ["VICG", "VIDP"]


def test_route_layover_and_rail_reported_delay_handlers(monkeypatch) -> None:
    store = LocalFogStore()
    suite = FakeFogSuite()
    for code, iata, city in (("VIDP", "DEL", "Delhi"), ("VISR", "SXR", "Srinagar")):
        snap = build_historical_replay_snapshot(code)
        snap["iata"] = iata
        snap["city"] = city
        snap["is_replay"] = False
        snap["effective_rvr_m"] = 2200
        snap["cat_category"] = "NORMAL"
        snap["cat_severity"] = 0
        for vkey in ("verdict_jet", "verdict_regional"):
            if isinstance(snap.get(vkey), dict):
                snap[vkey] = {**snap[vkey], "verdict": "ON_TIME", "current_rvr_m": 2200, "worst_taf_cat": "NORMAL"}
        store.record_snapshot(snap)

    # /api/route without layover_min keeps clean legacy payload
    r_plain = handle_api_request(
        _ev("GET", "/api/route", qs={"origin": "VIDP", "dest": "VISR"}),
        store=store,
        aws_suite=suite,
    )
    assert r_plain["statusCode"] == 200
    assert "connection" not in json.loads(r_plain["body"])

    # /api/route with layover_min + reported_delay_min + data_age_min
    r_conn = handle_api_request(
        _ev(
            "GET",
            "/api/route",
            qs={
                "origin": "VIDP",
                "dest": "VISR",
                "layover_min": "90",
                "reported_delay_min": "60",
                "data_age_min": "75",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert r_conn["statusCode"] == 200
    body = json.loads(r_conn["body"])
    assert body["connection"]["alert_action"] == "REBOOK_NOW"
    assert body["connection"]["delay_source"] == "reported"
    assert body["connection"]["patchy_update_buffer_min"] == 25

    # /api/rail/connection honors reported_delay_min
    rail_resp = handle_api_request(
        _ev(
            "POST",
            "/api/rail/connection",
            {
                "origin": "VIDP",
                "dest": "VISR",
                "layover_min": 60,
                "reported_delay_min": 45,
                "data_age_min": 5,
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert rail_resp["statusCode"] == 200
    rail_body = json.loads(rail_resp["body"])
    assert rail_body["delay_source"] == "reported"
    assert rail_body["reported_delay_min"] == 45
    assert rail_body["alert_action"] == "WARN_EARLY"

    # FOGGATE_AWS_REGION overrides AWS_REGION (e.g. Vercel's us-east-1 default)
    monkeypatch.setenv("AWS_REGION", "us-east-1")
    monkeypatch.setenv("FOGGATE_AWS_REGION", "ap-southeast-2")
    health = handle_api_request(_ev("GET", "/api/health"), store=store)
    assert health["statusCode"] == 200
    assert json.loads(health["body"])["region"] == "ap-southeast-2"


def test_corridor_replay_updates_all_airports_and_rail_hubs(monkeypatch) -> None:
    from foggate import handlers

    monkeypatch.setattr(handlers, "assemble_rail_hub_snapshots", lambda codes=None, existing_airports=None: [])
    handlers._clear_rail_cache()

    store = LocalFogStore()
    suite = FakeFogSuite()
    resp = handle_api_request(
        _ev("POST", "/api/replay", {"icao": "VIDP", "enabled": True, "corridor": True}),
        store=store,
        aws_suite=suite,
    )
    assert resp["statusCode"] == 200
    body = json.loads(resp["body"])
    corridor = {a["icao"]: a for a in body["corridor_airports"]}
    assert set(corridor.keys()) == {"VIDP", "VICG", "VIAR", "VILK", "VIJP", "VISR"}
    assert corridor["VIDP"]["effective_rvr_m"] == 50
    assert corridor["VICG"]["effective_rvr_m"] == 350
    assert corridor["VISR"]["effective_rvr_m"] == 2400

    rail_resp = handle_api_request(_ev("GET", "/api/rail/hubs"), store=store, aws_suite=suite)
    assert rail_resp["statusCode"] == 200
    hubs = {h["station_code"]: h for h in json.loads(rail_resp["body"])["rail_hubs"]}
    assert hubs["NDLS"]["effective_rvr_m"] == 50
    assert hubs["UMB"]["effective_rvr_m"] == 350
    assert hubs["LKO"]["effective_rvr_m"] == 250
    assert hubs["JAT"]["effective_rvr_m"] == 2400

    pnbe_resp = handle_api_request(
        _ev("POST", "/api/replay", {"icao": "PNBE", "enabled": True, "corridor": True}),
        store=store,
        aws_suite=suite,
    )
    assert pnbe_resp["statusCode"] == 200


def test_audit_fixes_triggered_by_dlq_retry_and_corridor_watch_dispatch(monkeypatch) -> None:
    import urllib.error
    from foggate import handlers

    monkeypatch.delenv("FOGGATE_DISABLE_OUTBOUND_PUSH", raising=False)
    monkeypatch.setattr(handlers, "assemble_rail_hub_snapshots", lambda codes=None, existing_airports=None: [])
    handlers._clear_rail_cache()

    # 1. Destination-side flight alert names triggered_by airport (VIDP), not clear origin (VIJP)
    class _FakeResp:
        status = 200

        def __enter__(self):
            return self

        def __exit__(self, exc_type, exc, tb):
            return False

    with patch("urllib.request.urlopen", return_value=_FakeResp()) as mock_open:
        push = deliver_live_push(
            {
                "travel_mode": "flights",
                "passenger_contact": "ntfy:dest-flight-test",
                "flight_number": "6E-512",
                "icao": "VIJP",
                "dest_icao": "VIDP",
                "triggered_by": "VIDP",
                "effective_rvr_m": 50,
                "cat_category": "CAT_IIIB",
            }
        )
        assert push["delivered"] is True
        assert b"Runway visibility at VIDP dropped to 50 m" in mock_open.call_args[0][0].data

    # 2. Failed ntfy push causes alert_consumer_handler to return batchItemFailures for SQS DLQ retry
    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("down")):
        out = alert_consumer_handler(
            {
                "Records": [
                    {
                        "messageId": "ntfy-fail-1",
                        "body": json.dumps(
                            {
                                "passenger_contact": "ntfy:outage-topic",
                                "flight_number": "6E-204",
                                "icao": "VIDP",
                                "effective_rvr_m": 50,
                            }
                        ),
                    }
                ]
            },
            None,
        )
        assert out["batchItemFailures"] == [{"itemIdentifier": "ntfy-fail-1"}]

    # 3. corridor=True replay also alerts a watch armed on non-VIDP fogged hub (UMB / VICG)
    store = LocalFogStore()
    suite = FakeFogSuite()
    w = handle_api_request(
        _ev(
            "POST",
            "/api/watches",
            {
                "icao": "UMB",
                "travel_mode": "trains",
                "flight_number": "12012",
                "passenger_contact": "umb-user@example.com",
                "idempotency_key": "idem-umb-corridor-1",
            },
        ),
        store=store,
        aws_suite=suite,
    )
    assert w["statusCode"] == 201
    replay = handle_api_request(
        _ev("POST", "/api/replay", {"icao": "VIDP", "enabled": True, "corridor": True}),
        store=store,
        aws_suite=suite,
    )
    assert replay["statusCode"] == 200
    assert json.loads(replay["body"])["alerts_dispatched"] == 1
    assert any(a["icao"] == "UMB" for a in suite.enqueued_alerts)
