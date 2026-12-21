"""Lambda handlers for FogGate HTTP API v2, EventBridge fan-out, SQS workers, and Step Functions."""

from __future__ import annotations

import base64
import json
import os
import time
from pathlib import Path
from typing import Any

from foggate.aws_services import AwsServiceSuite, deliver_live_push
from foggate.feeds import (
    JAN_2024_RAIL_REPLAY_VIS,
    assemble_airport_snapshots,
    assemble_rail_hub_snapshots,
    build_corridor_replay_snapshots,
    build_historical_replay_snapshot,
    build_rail_replay_snapshot,
)
from foggate.icao_parser import (
    AIRPORTS,
    ICAO_TO_RAIL_CODE,
    RAIL_HUBS,
    RAIL_STATIONS,
    build_bilingual_plain_text,
    build_bilingual_ssml,
    evaluate_rail_connection,
    evaluate_route_verdict,
)
from foggate.store import (
    DuplicateWatchError,
    DynamoDBFogStore,
    LocalFogStore,
    TransitionConflictError,
    run_concurrency_race,
)

STATIC_HTML_PATH = Path(__file__).resolve().parent / "static" / "index.html"
_LOCAL_STORE: LocalFogStore | None = None
_DDB_STORE: DynamoDBFogStore | None = None
_DDB_STORE_KEY: tuple[str, str, str] | None = None
_RAIL_HUBS_CACHE: dict[str, Any] = {"ts": 0.0, "hubs": {}}
_RAIL_HUBS_TTL_S = 300.0


def _clear_rail_cache() -> None:
    _RAIL_HUBS_CACHE["ts"] = 0.0
    _RAIL_HUBS_CACHE["hubs"] = {}


def _get_rail_hubs_map(
    store: Any,
    force_refresh: bool = False,
    rail_snapshots_fn: Any = None,
) -> dict[str, dict[str, Any]]:
    """Return cached 10-hub rail weather map, overlaying live VIDP replay state onto NDLS."""
    now = time.time()
    cached_hubs: dict[str, dict[str, Any]] = _RAIL_HUBS_CACHE.get("hubs") or {}
    if force_refresh or not cached_hubs or (now - float(_RAIL_HUBS_CACHE.get("ts", 0.0))) > _RAIL_HUBS_TTL_S:
        existing_airports = {
            str(item["icao"]).upper(): item
            for item in (store.list_airports() or [])
            if item.get("icao")
        }
        fn = rail_snapshots_fn or assemble_rail_hub_snapshots
        snaps = fn(list(RAIL_HUBS.keys()), existing_airports=existing_airports)
        cached_hubs = {str(s["station_code"]).upper(): s for s in snaps}
        _RAIL_HUBS_CACHE["ts"] = now
        _RAIL_HUBS_CACHE["hubs"] = cached_hubs

    out = {k: dict(v) for k, v in cached_hubs.items()}
    vidp = store.get_airport("VIDP")
    if vidp and vidp.get("is_replay"):
        vicg = store.get_airport("VICG")
        vilk = store.get_airport("VILK")
        corridor_active = bool((vicg and vicg.get("is_replay")) or (vilk and vilk.get("is_replay")))
        if corridor_active:
            for r_code, vis_m in JAN_2024_RAIL_REPLAY_VIS.items():
                if r_code in RAIL_HUBS:
                    out[r_code] = build_rail_replay_snapshot(r_code, vis_m=vis_m)
        else:
            out["NDLS"] = build_rail_replay_snapshot("NDLS")
    return out


def get_store() -> Any:
    """Use cached DynamoDBFogStore when FOGGATE_TABLE is set, else LocalFogStore."""
    global _LOCAL_STORE, _DDB_STORE, _DDB_STORE_KEY
    table = os.environ.get("FOGGATE_TABLE", "")
    if table:
        region = os.environ.get("FOGGATE_AWS_REGION") or os.environ.get("AWS_REGION", "ap-southeast-2")
        endpoint = os.environ.get("AWS_ENDPOINT_URL", "")
        key = (table, region, endpoint)
        if _DDB_STORE is None or _DDB_STORE_KEY != key:
            _DDB_STORE = DynamoDBFogStore(table_name=table, region_name=region)
            _DDB_STORE_KEY = key
        return _DDB_STORE
    if _LOCAL_STORE is None:
        _LOCAL_STORE = LocalFogStore(os.environ.get("FOGGATE_LOCAL_DB", ":memory:"))
    return _LOCAL_STORE


def get_aws_suite() -> AwsServiceSuite:
    return AwsServiceSuite()


def _json_resp(status: int, body: Any) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {
            "Content-Type": "application/json; charset=utf-8",
            "Access-Control-Allow-Origin": "*",
            "Access-Control-Allow-Headers": "Content-Type,X-Idempotency-Key",
            "Access-Control-Allow-Methods": "GET,POST,OPTIONS",
        },
        "body": json.dumps(body),
    }


def _html_resp(status: int, html: str) -> dict[str, Any]:
    return {
        "statusCode": status,
        "headers": {"Content-Type": "text/html; charset=utf-8", "Cache-Control": "no-cache"},
        "body": html,
    }


def _parse_body(event: dict[str, Any]) -> dict[str, Any]:
    raw = event.get("body") or "{}"
    if event.get("isBase64Encoded"):
        raw = base64.b64decode(raw).decode("utf-8")
    if isinstance(raw, dict):
        return raw
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except json.JSONDecodeError:
        return {}


def _query_params(event: dict[str, Any]) -> dict[str, str]:
    raw = event.get("queryStringParameters") or {}
    if not isinstance(raw, dict):
        return {}
    return {str(k).lower(): str(v) for k, v in raw.items() if v is not None}


def _normalize_tier(raw_tier: str) -> str:
    val = str(raw_tier or "").strip().upper()
    if val in ("CAT1_REGIONAL", "REGIONAL", "SMALL", "SMALL_PLANE", "TURBOPROP"):
        return "CAT1_REGIONAL"
    return "CAT3B_JET"


def _attach_fresh_urls(item: dict[str, Any], suite: AwsServiceSuite) -> dict[str, Any]:
    out = dict(item)
    if out.get("polly_key"):
        out["polly_url"] = suite.presign_audio_key(out["polly_key"])
    out["briefing_text"] = build_bilingual_plain_text(out)
    return out


def _trigger_or_run_briefing(
    store: Any, suite: AwsServiceSuite, stored: dict[str, Any]
) -> dict[str, Any]:
    """Start Step Functions transition workflow, or execute inline when local."""
    payload = {
        "icao": stored["icao"],
        "state_epoch": int(stored["state_epoch"]),
        "cat_category": stored["cat_category"],
        "effective_rvr_m": int(stored["effective_rvr_m"]),
        "prev_cat": stored.get("prev_cat", "NONE"),
        "is_replay": bool(stored.get("is_replay", False)),
    }
    if suite.sfn_arn:
        arn = suite.start_transition_workflow(payload)
        updated = store.attach_briefing(stored["icao"], stored.get("polly_key", ""), arn)
        return _attach_fresh_urls(updated, suite)

    b_out = handle_sfn_briefing(payload, store=store, aws_suite=suite)
    d_out = handle_sfn_dispatch(b_out, store=store, aws_suite=suite)
    latest = store.get_airport(stored["icao"]) or stored
    latest = _attach_fresh_urls(latest, suite)
    latest["polly_url"] = b_out.get("polly_url", latest.get("polly_url", ""))
    latest["alerts_dispatched"] = d_out.get("alerts_dispatched", 0)
    return latest


def handle_api_request(
    event: dict[str, Any],
    store: Any | None = None,
    aws_suite: AwsServiceSuite | None = None,
    snapshots_fn: Any = assemble_airport_snapshots,
) -> dict[str, Any]:
    """Route HTTP API v2 requests cleanly from DynamoDB/SQLite state."""
    store = store or get_store()
    suite = aws_suite or get_aws_suite()

    http_ctx = event.get("requestContext", {}).get("http", {})
    method = str(http_ctx.get("method") or event.get("httpMethod") or "GET").upper()
    path = str(event.get("rawPath") or event.get("path") or "/")

    if method == "OPTIONS":
        return _json_resp(204, {})

    if method == "GET" and path == "/":
        html = STATIC_HTML_PATH.read_text(encoding="utf-8") if STATIC_HTML_PATH.exists() else "<h1>FogGate</h1>"
        return _html_resp(200, html)

    if method == "GET" and path == "/api/health":
        return _json_resp(
            200,
            {
                "service": "foggate",
                "status": "ok",
                "region": suite.region_name,
                "store_backend": "dynamodb" if isinstance(store, DynamoDBFogStore) else "local-sqlite",
                "sfn_configured": bool(suite.sfn_arn),
                "polly_voice": "Aditi",
                "eventbridge_schedule": "rate(15 minutes)",
                "hubs_count": len(AIRPORTS),
            },
        )

    if method == "GET" and path == "/api/airports":
        items = store.list_airports()
        if not items:
            # Cold-boot seed once without hammering OpenSky synchronously if table is empty
            for snap in snapshots_fn(list(AIRPORTS.keys()), include_opensky=True):
                try:
                    stored, _, _ = store.record_snapshot(snap)
                    items.append(stored)
                except TransitionConflictError:
                    pass
        items = [_attach_fresh_urls(x, suite) for x in items]
        return _json_resp(200, {"airports": items})

    if method == "POST" and path == "/api/ingest":
        body = _parse_body(event)
        requested_icao = body.get("icao")
        icaos = [str(requested_icao).upper()] if requested_icao else list(AIRPORTS.keys())
        for code in icaos:
            if code not in AIRPORTS:
                return _json_resp(400, {"error": "unknown_icao", "icao": code})

        force_briefing = bool(body.get("force_briefing", False))
        results: list[dict[str, Any]] = []
        transitions: list[str] = []
        for snap in snapshots_fn(icaos, include_opensky=True):
            try:
                stored, transitioned, prev_cat = store.record_snapshot(
                    snap, force_transition=force_briefing
                )
            except TransitionConflictError:
                continue
            if transitioned:
                transitions.append(f"{stored['icao']}:{prev_cat}->{stored['cat_category']}")
                stored = _trigger_or_run_briefing(store, suite, stored)
            results.append(_attach_fresh_urls(stored, suite))

        _clear_rail_cache()
        return _json_resp(200, {"ingested": len(results), "transitions": transitions, "airports": results})

    if method == "POST" and path == "/api/replay":
        body = _parse_body(event)
        raw_code = str(body.get("icao") or "VIDP").upper()
        if raw_code in RAIL_HUBS:
            mapped = str(RAIL_HUBS[raw_code]["metar_icao"] or "VIDP")
            icao = mapped if mapped in AIRPORTS else "VIDP"
        else:
            icao = raw_code
        if icao not in AIRPORTS:
            return _json_resp(400, {"error": "unknown_icao", "icao": raw_code})
        is_corridor = bool(body.get("corridor", False))
        corridor_snaps: list[dict[str, Any]] = build_corridor_replay_snapshots() if is_corridor else []
        if is_corridor and icao != "VIDP":
            snap = next((s for s in corridor_snaps if s["icao"] == icao), build_historical_replay_snapshot(icao))
        else:
            snap = build_historical_replay_snapshot(icao)
        try:
            stored, _, _ = store.record_snapshot(snap, force_transition=True)
        except TransitionConflictError:
            return _json_resp(409, {"error": "transition_conflict", "icao": icao})
        _clear_rail_cache()
        ssml = build_bilingual_ssml(stored)
        polly_key, polly_url = suite.synthesize_aditi_ssml_to_s3(
            stored["icao"], int(stored["state_epoch"]), ssml
        )
        arn = ""
        if suite.sfn_arn:
            arn = suite.start_transition_workflow(
                {
                    "icao": stored["icao"],
                    "state_epoch": int(stored["state_epoch"]),
                    "cat_category": stored["cat_category"],
                    "effective_rvr_m": int(stored["effective_rvr_m"]),
                    "prev_cat": stored.get("prev_cat", "NONE"),
                    "is_replay": True,
                    "polly_key": polly_key,
                    "polly_url": polly_url,
                }
            )
            dispatch_out = {}
        else:
            dispatch_out = handle_sfn_dispatch(
                {
                    "icao": stored["icao"],
                    "state_epoch": int(stored["state_epoch"]),
                    "cat_category": stored["cat_category"],
                    "effective_rvr_m": int(stored["effective_rvr_m"]),
                    "is_replay": True,
                    "polly_key": polly_key,
                    "polly_url": polly_url,
                },
                store=store,
                aws_suite=suite,
            )
        updated = store.attach_briefing(stored["icao"], polly_key, arn)
        updated["polly_url"] = polly_url
        updated["briefing_text"] = build_bilingual_plain_text(updated)
        if dispatch_out:
            updated["alerts_dispatched"] = dispatch_out.get("alerts_dispatched", 0)
            updated["live_pushes_sent"] = dispatch_out.get("live_pushes_sent", 0)
        if arn:
            updated["sfn_status"] = suite.describe_execution(arn)
        if is_corridor:
            corridor_list: list[dict[str, Any]] = [dict(updated)]
            extra_dispatched = 0
            extra_pushes = 0
            for csnap in corridor_snaps:
                if csnap["icao"] == stored["icao"]:
                    continue
                try:
                    cstored, _, _ = store.record_snapshot(csnap, force_transition=False)
                    corridor_list.append(_attach_fresh_urls(cstored, suite))
                except TransitionConflictError:
                    existing_c = store.get_airport(csnap["icao"])
                    if existing_c:
                        corridor_list.append(_attach_fresh_urls(existing_c, suite))
                        cstored = existing_c
                    else:
                        continue
                if not suite.sfn_arn and int(csnap.get("effective_rvr_m", 5000)) < 800:
                    c_out = handle_sfn_dispatch(
                        {
                            "icao": csnap["icao"],
                            "state_epoch": int(cstored.get("state_epoch", 1)),
                            "cat_category": csnap["cat_category"],
                            "effective_rvr_m": int(csnap["effective_rvr_m"]),
                            "is_replay": True,
                            "polly_url": polly_url,
                        },
                        store=store,
                        aws_suite=suite,
                    )
                    extra_dispatched += int(c_out.get("alerts_dispatched", 0))
                    extra_pushes += int(c_out.get("live_pushes_sent", 0))
            if not suite.sfn_arn:
                updated["alerts_dispatched"] = int(updated.get("alerts_dispatched", 0)) + extra_dispatched
                updated["live_pushes_sent"] = int(updated.get("live_pushes_sent", 0)) + extra_pushes
            _clear_rail_cache()
            updated["corridor_airports"] = corridor_list
        return _json_resp(200, updated)

    if method == "POST" and path == "/api/bench/race":
        body = _parse_body(event)
        try:
            workers = int(body.get("workers", 50))
        except (TypeError, ValueError):
            workers = 50
        return _json_resp(200, run_concurrency_race(workers=workers))

    if method == "GET" and path == "/api/rail/hubs":
        qs = _query_params(event)
        force = qs.get("refresh", "").lower() in ("1", "true", "yes")
        hubs_map = _get_rail_hubs_map(store, force_refresh=force)
        ordered = [hubs_map[c] for c in RAIL_HUBS.keys() if c in hubs_map]
        return _json_resp(200, {"rail_hubs": ordered, "count": len(ordered)})

    if method in ("GET", "POST") and path == "/api/rail/connection":
        params = _query_params(event) if method == "GET" else {k.lower(): v for k, v in _parse_body(event).items()}
        origin_code = str(params.get("origin") or "NDLS").upper().strip()
        dest_code = str(params.get("dest") or "").upper().strip()
        try:
            layover_min = int(params.get("layover_min", 45))
        except (TypeError, ValueError):
            layover_min = 45
        try:
            data_age_min = int(params.get("data_age_min", 15))
        except (TypeError, ValueError):
            data_age_min = 15
        try:
            reported_delay_min = int(params.get("reported_delay_min", 0))
        except (TypeError, ValueError):
            reported_delay_min = 0

        valid_origin = origin_code in AIRPORTS or origin_code in RAIL_HUBS
        valid_dest = (not dest_code) or (dest_code in AIRPORTS) or (dest_code in RAIL_HUBS)
        if not valid_origin or not valid_dest:
            return _json_resp(
                400,
                {"error": "invalid_rail_station", "origin": origin_code, "dest": dest_code},
            )

        # Preserve legacy ICAO-only store path so mocked unit tests make zero network calls
        if origin_code in AIRPORTS and (not dest_code or dest_code in AIRPORTS):
            codes = [origin_code] + ([dest_code] if dest_code and dest_code != origin_code else [])
            missing = [c for c in codes if not store.get_airport(c)]
            if missing:
                for snap in snapshots_fn(missing, include_opensky=False):
                    try:
                        store.record_snapshot(snap)
                    except TransitionConflictError:
                        pass
            orig_snap = store.get_airport(origin_code)
            dest_snap = store.get_airport(dest_code) if dest_code and dest_code != origin_code else None
        else:
            hubs_map = _get_rail_hubs_map(store)
            orig_r_code = ICAO_TO_RAIL_CODE.get(origin_code, origin_code)
            dest_r_code = ICAO_TO_RAIL_CODE.get(dest_code, dest_code) if dest_code else ""
            orig_snap = hubs_map.get(orig_r_code)
            if not orig_snap and origin_code in AIRPORTS:
                orig_snap = store.get_airport(origin_code)
            dest_snap = None
            if dest_r_code and dest_r_code != orig_r_code:
                dest_snap = hubs_map.get(dest_r_code)
                if not dest_snap and dest_code in AIRPORTS:
                    dest_snap = store.get_airport(dest_code)

        if not orig_snap:
            return _json_resp(404, {"error": "rail_data_unavailable"})
        res = evaluate_rail_connection(
            orig_snap,
            dest_snap,
            scheduled_layover_min=layover_min,
            data_age_min=data_age_min,
            reported_delay_min=reported_delay_min,
        )
        res["reference_stations_count"] = len(RAIL_HUBS)
        return _json_resp(200, res)

    if method == "GET" and path == "/api/route":
        qs = _query_params(event)
        origin_icao = qs.get("origin", "").upper().strip()
        dest_icao = qs.get("dest", "").upper().strip()
        tier = _normalize_tier(qs.get("tier", "CAT3B_JET"))
        if origin_icao not in AIRPORTS or dest_icao not in AIRPORTS:
            return _json_resp(
                400,
                {
                    "error": "invalid_route_airports",
                    "origin": origin_icao,
                    "dest": dest_icao,
                },
            )
        missing = [c for c in dict.fromkeys([origin_icao, dest_icao]) if not store.get_airport(c)]
        if missing:
            for snap in snapshots_fn(missing, include_opensky=True):
                try:
                    store.record_snapshot(snap)
                except TransitionConflictError:
                    pass
        orig_snap = store.get_airport(origin_icao)
        dest_snap = store.get_airport(dest_icao)
        if not orig_snap or not dest_snap:
            return _json_resp(404, {"error": "route_data_unavailable"})
        raw_layover = qs.get("layover_min", "").strip()
        layover_min: int | None = None
        if raw_layover:
            try:
                parsed_layover = int(raw_layover)
                if parsed_layover > 0:
                    layover_min = parsed_layover
            except ValueError:
                layover_min = None
        try:
            reported_delay_min = int(qs.get("reported_delay_min", 0) or 0)
        except ValueError:
            reported_delay_min = 0
        try:
            data_age_min = int(qs.get("data_age_min", 15) or 15)
        except ValueError:
            data_age_min = 15
        return _json_resp(
            200,
            evaluate_route_verdict(
                orig_snap,
                dest_snap,
                aircraft_tier=tier,
                layover_min=layover_min,
                reported_delay_min=reported_delay_min,
                data_age_min=data_age_min,
            ),
        )

    if method == "GET" and path == "/api/watches":
        qs = _query_params(event)
        q_icao = qs.get("icao", "").upper().strip() or None
        return _json_resp(200, {"watches": store.list_watches(icao=q_icao)})

    if method == "POST" and path == "/api/watches":
        body = _parse_body(event)
        icao = str(body.get("icao") or "VIDP").upper().strip()
        if icao not in AIRPORTS and icao not in RAIL_HUBS:
            return _json_resp(400, {"error": "unknown_icao", "icao": icao})
        dest_icao = str(body.get("dest_icao") or "").upper().strip()
        if dest_icao and dest_icao not in AIRPORTS and dest_icao not in RAIL_HUBS:
            return _json_resp(400, {"error": "unknown_dest_icao", "dest_icao": dest_icao})
        flight_number = str(
            body.get("flight_number") or body.get("flight_no") or "6E-204"
        ).strip()
        aircraft_tier = _normalize_tier(
            str(body.get("aircraft_tier") or body.get("aircraft_type") or "CAT3B_JET")
        )
        passenger_contact = str(
            body.get("passenger_contact") or body.get("contact") or "passenger@example.com"
        ).strip()
        headers = {k.lower(): v for k, v in (event.get("headers") or {}).items()}
        idempotency_key = str(
            body.get("idempotency_key") or headers.get("x-idempotency-key") or ""
        ).strip()
        if not idempotency_key:
            return _json_resp(400, {"error": "idempotency_key_required"})

        travel_mode = "trains" if str(body.get("travel_mode") or "").lower().startswith("train") else "flights"
        try:
            watch = store.create_watch(
                icao=icao,
                flight_number=flight_number,
                aircraft_tier=aircraft_tier,
                passenger_contact=passenger_contact,
                idempotency_key=idempotency_key,
                dest_icao=dest_icao,
                travel_mode=travel_mode,
            )
            return _json_resp(201, watch)
        except DuplicateWatchError as exc:
            return _json_resp(
                409,
                {
                    "error": "duplicate_idempotency_key",
                    "existing_watch_id": exc.existing_watch_id,
                    "message": str(exc),
                },
            )

    parts = [p for p in path.split("/") if p]
    if method == "GET" and len(parts) == 3 and parts[0] == "api" and parts[1] == "airports":
        icao = parts[2].upper()
        item = store.get_airport(icao)
        if not item and icao in AIRPORTS:
            for snap in snapshots_fn([icao], include_opensky=True):
                try:
                    item, _, _ = store.record_snapshot(snap)
                except TransitionConflictError:
                    item = store.get_airport(icao)
        if not item:
            return _json_resp(404, {"error": "airport_not_found", "icao": icao})
        item = _attach_fresh_urls(item, suite)
        if item.get("sfn_execution_arn"):
            item["sfn_status"] = suite.describe_execution(item["sfn_execution_arn"])
        return _json_resp(200, item)

    return _json_resp(404, {"error": "route_not_found", "method": method, "path": path})


def api_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return handle_api_request(event)


def ingest_scheduler_handler(
    event: dict[str, Any], context: Any, aws_suite: AwsServiceSuite | None = None
) -> dict[str, Any]:
    """EventBridge 15-minute cron handler fanning out hubs to SQS ingest queue."""
    suite = aws_suite or get_aws_suite()
    msg_ids = suite.enqueue_ingest_airports(list(AIRPORTS.keys()))
    return {"enqueued": len(msg_ids), "message_ids": msg_ids}


def handle_ingest_worker(
    event: dict[str, Any],
    store: Any | None = None,
    aws_suite: AwsServiceSuite | None = None,
    snapshots_fn: Any = assemble_airport_snapshots,
) -> dict[str, Any]:
    """SQS ingest worker writing METAR/TAF/OpenSky deltas and starting SFN on CAT shift."""
    store = store or get_store()
    suite = aws_suite or get_aws_suite()
    failures: list[dict[str, str]] = []
    processed = 0
    for rec in event.get("Records", []):
        msg_id = str(rec.get("messageId", "unknown"))
        try:
            body = json.loads(rec.get("body", "{}"))
            icao = str(body.get("icao", "")).upper()
            if icao not in AIRPORTS:
                continue
            snaps = snapshots_fn([icao], include_opensky=True)
            for snap in snaps:
                try:
                    stored, transitioned, _ = store.record_snapshot(snap)
                    if transitioned and suite.sfn_arn:
                        arn = suite.start_transition_workflow(
                            {
                                "icao": stored["icao"],
                                "state_epoch": int(stored["state_epoch"]),
                                "cat_category": stored["cat_category"],
                                "effective_rvr_m": int(stored["effective_rvr_m"]),
                                "prev_cat": stored.get("prev_cat", "NONE"),
                                "is_replay": False,
                            }
                        )
                        store.attach_briefing(stored["icao"], "", arn)
                except TransitionConflictError:
                    pass
            processed += 1
        except Exception:
            failures.append({"itemIdentifier": msg_id})
    return {"processed": processed, "batchItemFailures": failures}


def ingest_worker_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return handle_ingest_worker(event)


def handle_sfn_briefing(
    event: dict[str, Any],
    store: Any | None = None,
    aws_suite: AwsServiceSuite | None = None,
) -> dict[str, Any]:
    """Step Functions state 1: Generate bilingual Polly Aditi SSML MP3 into S3."""
    store = store or get_store()
    suite = aws_suite or get_aws_suite()
    icao = str(event.get("icao", "VIDP")).upper()
    snap = store.get_airport(icao) or event
    ssml = build_bilingual_ssml(snap)
    epoch = int(event.get("state_epoch", snap.get("state_epoch", 1)))
    polly_key = str(event.get("polly_key") or "")
    polly_url = str(event.get("polly_url") or "")
    if not polly_key:
        polly_key, polly_url = suite.synthesize_aditi_ssml_to_s3(icao, epoch, ssml)
    elif not polly_url:
        polly_url = suite.presign_audio_key(polly_key)
    if store.get_airport(icao):
        store.attach_briefing(icao, polly_key, "")
    return {
        "icao": icao,
        "state_epoch": epoch,
        "cat_category": event.get("cat_category", snap.get("cat_category", "NORMAL")),
        "effective_rvr_m": int(event.get("effective_rvr_m", snap.get("effective_rvr_m", 5000))),
        "is_replay": bool(event.get("is_replay", False)),
        "polly_key": polly_key,
        "polly_url": polly_url,
    }


def sfn_briefing_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return handle_sfn_briefing(event)


def handle_sfn_dispatch(
    event: dict[str, Any],
    store: Any | None = None,
    aws_suite: AwsServiceSuite | None = None,
) -> dict[str, Any]:
    """Step Functions state 2: Match armed passenger watches and enqueue SQS alerts."""
    store = store or get_store()
    suite = aws_suite or get_aws_suite()
    icao = str(event.get("icao", "VIDP")).upper()
    seen_ids: set[str] = set()
    watches: list[dict[str, Any]] = []
    lookup_codes = [icao]
    if icao == "VIDP":
        lookup_codes.append("NDLS")
    elif icao in ICAO_TO_RAIL_CODE:
        lookup_codes.append(ICAO_TO_RAIL_CODE[icao])
    for code in dict.fromkeys(lookup_codes):
        for w in store.list_watches(icao=code):
            wid = str(w.get("watch_id", ""))
            if wid and wid not in seen_ids:
                seen_ids.add(wid)
                watches.append(w)
    dispatched = 0
    live_pushes_sent = 0
    push_results: list[dict[str, Any]] = []
    for w in watches:
        payload = {
            "watch_id": w["watch_id"],
            "icao": w.get("icao") or icao,
            "triggered_by": icao,
            "dest_icao": w.get("dest_icao", ""),
            "travel_mode": w.get("travel_mode", "flights"),
            "flight_number": w["flight_number"],
            "aircraft_tier": w["aircraft_tier"],
            "passenger_contact": w["passenger_contact"],
            "cat_category": event.get("cat_category"),
            "effective_rvr_m": event.get("effective_rvr_m"),
            "polly_url": event.get("polly_url", ""),
            "is_replay": bool(event.get("is_replay", False)),
        }
        suite.enqueue_passenger_alert(payload)
        if not suite.alert_queue_url:
            push_res = deliver_live_push(payload)
            push_results.append(push_res)
            if push_res.get("delivered"):
                live_pushes_sent += 1
        store.mark_watch_alerted(w["watch_id"])
        dispatched += 1
    return {
        "icao": icao,
        "alerts_dispatched": dispatched,
        "live_pushes_sent": live_pushes_sent,
        "push_results": push_results,
    }


def sfn_dispatch_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    return handle_sfn_dispatch(event)


def alert_consumer_handler(event: dict[str, Any], context: Any) -> dict[str, Any]:
    """SQS passenger alert consumer with partial batch failure safety."""
    failures: list[dict[str, str]] = []
    processed = 0
    for rec in event.get("Records", []):
        msg_id = str(rec.get("messageId", "unknown"))
        try:
            body = json.loads(rec.get("body", "{}"))
            push_res = deliver_live_push(body)
            if (
                push_res.get("provider") == "ntfy"
                and not push_res.get("delivered")
                and push_res.get("reason") != "invalid_topic"
            ):
                failures.append({"itemIdentifier": msg_id})
                continue
            print(
                json.dumps(
                    {
                        "event": "FOGGATE_PASSENGER_ALERT_DISPATCHED",
                        "message_id": msg_id,
                        "watch_id": body.get("watch_id"),
                        "icao": body.get("icao"),
                        "dest_icao": body.get("dest_icao", ""),
                        "flight_number": body.get("flight_number"),
                        "cat_category": body.get("cat_category"),
                        "effective_rvr_m": body.get("effective_rvr_m"),
                        "push_result": push_res,
                    }
                )
            )
            processed += 1
        except Exception:
            failures.append({"itemIdentifier": msg_id})
    return {"processed": processed, "batchItemFailures": failures}
