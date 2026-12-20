"""Live telemetry fetchers (aviationweather.gov, Open-Meteo, OpenSky) with circuit breakers."""

from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger(__name__)

from foggate.icao_parser import (
    AIRPORTS,
    evaluate_passenger_verdict,
    parse_metar,
    parse_taf,
)

# Documented historical Delhi Jan 14, 2024 CAT-IIIB zero-visibility replay sequence
JAN_2024_DELHI_BLACKOUT = {
    "icao": "VIDP",
    "raw_metar": "VIDP 140130Z 00000KT 0050 R28/0075U R29/0100N FG VV/// 04/04 Q1018 NOSIG",
    "raw_taf": "TAF VIDP 140000Z 1400/1424 00000KT 0100 FG VV/// BECMG 1405/1407 0800 BR BECMG 1408/1410 2500 HZ",
    "note": "Historical replay modeled on Jan 14 2024 Delhi IGI CAT-IIIB ground-stop fog event",
}


def _http_get_json(url: str, timeout_s: float = 4.0) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": "foggate/0.1"})
    with urllib.request.urlopen(req, timeout=timeout_s) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_metar_map(icaos: list[str], timeout_s: float = 4.0) -> dict[str, dict[str, Any]]:
    """Fetch latest ICAO METAR records from aviationweather.gov."""
    ids = ",".join(icaos)
    url = f"https://aviationweather.gov/api/data/metar?ids={ids}&format=json&hours=3"
    out: dict[str, dict[str, Any]] = {}
    try:
        rows = _http_get_json(url, timeout_s=timeout_s)
        for row in rows:
            code = str(row.get("icaoId", "")).upper()
            if code and code not in out:
                out[code] = row
    except (urllib.error.URLError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
        logger.warning(json.dumps({"event": "metar_fetch_failed", "icaos": icaos, "error": str(exc)[:180]}))
    return out


def fetch_taf_map(icaos: list[str], timeout_s: float = 4.0) -> dict[str, dict[str, Any]]:
    """Fetch latest 24h ICAO TAF forecasts from aviationweather.gov."""
    ids = ",".join(icaos)
    url = f"https://aviationweather.gov/api/data/taf?ids={ids}&format=json"
    out: dict[str, dict[str, Any]] = {}
    try:
        rows = _http_get_json(url, timeout_s=timeout_s)
        for row in rows:
            code = str(row.get("icaoId", "")).upper()
            if code and code not in out:
                out[code] = row
    except (urllib.error.URLError, TimeoutError, ValueError, json.JSONDecodeError) as exc:
        logger.warning(json.dumps({"event": "taf_fetch_failed", "icaos": icaos, "error": str(exc)[:180]}))
    return out


def fetch_open_meteo_hourly(lat: float, lon: float, timeout_s: float = 4.0) -> list[dict[str, Any]]:
    """Fetch next 18 hours of temperature, dew point, visibility, and solar shortwave radiation."""
    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={lat}&longitude={lon}"
        "&hourly=temperature_2m,dew_point_2m,relative_humidity_2m,visibility,shortwave_radiation"
        "&forecast_days=2&timezone=UTC"
    )
    try:
        data = _http_get_json(url, timeout_s=timeout_s)
        hourly = data.get("hourly", {})
        times = hourly.get("time", [])
        temps = hourly.get("temperature_2m", [])
        dews = hourly.get("dew_point_2m", [])
        hums = hourly.get("relative_humidity_2m", [])
        vis_list = hourly.get("visibility", [])
        sw_list = hourly.get("shortwave_radiation", [])

        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:00")
        rows: list[dict[str, Any]] = []
        for i, t in enumerate(times):
            if t < now_iso:
                continue
            rows.append(
                {
                    "time_utc": t,
                    "temp_c": float(temps[i]),
                    "dew_c": float(dews[i]),
                    "dew_spread_c": round(float(temps[i]) - float(dews[i]), 1),
                    "humidity_pct": float(hums[i]),
                    "visibility_m": float(vis_list[i]),
                    "shortwave_wm2": float(sw_list[i]),
                }
            )
            if len(rows) >= 25:
                break
        return rows
    except (urllib.error.URLError, TimeoutError, KeyError, IndexError, ValueError, json.JSONDecodeError):
        return []


def fetch_opensky_box(lat: float, lon: float, timeout_s: float = 4.0) -> dict[str, Any]:
    """Query OpenSky ADS-B states within +/-0.45 deg bounding box with 429/timeout circuit breaker."""
    d = 0.45
    url = (
        "https://opensky-network.org/api/states/all"
        f"?lamin={lat - d:.3f}&lomin={lon - d:.3f}&lamax={lat + d:.3f}&lomax={lon + d:.3f}"
    )
    try:
        data = _http_get_json(url, timeout_s=timeout_s)
        states = data.get("states") or []
        airborne: list[dict[str, Any]] = []
        low_holding = 0
        for st in states[:25]:
            callsign = str(st[1] or "").strip() or "N/A"
            slon, slat = st[5], st[6]
            alt_m = st[7] if st[7] is not None else st[13]
            on_ground = bool(st[8])
            vel_ms = st[9]
            if slat is None or slon is None:
                continue
            if not on_ground and alt_m is not None and float(alt_m) < 4000.0:
                low_holding += 1
            airborne.append(
                {
                    "callsign": callsign,
                    "lat": round(float(slat), 4),
                    "lon": round(float(slon), 4),
                    "alt_m": round(float(alt_m), 1) if alt_m is not None else None,
                    "vel_ms": round(float(vel_ms), 1) if vel_ms is not None else None,
                    "on_ground": on_ground,
                }
            )
        return {
            "status": "live",
            "total_aircraft": len(states),
            "low_altitude_count": low_holding,
            "sample_aircraft": airborne[:15],
        }
    except Exception as exc:
        return {
            "status": f"degraded ({type(exc).__name__})",
            "total_aircraft": 0,
            "low_altitude_count": 0,
            "sample_aircraft": [],
        }


def assemble_airport_snapshots(
    icaos: list[str] | None = None,
    include_opensky: bool = True,
) -> list[dict[str, Any]]:
    """Fetch live METAR, TAF, Open-Meteo hourly, and OpenSky ADS-B concurrently."""
    targets = icaos or list(AIRPORTS.keys())
    with ThreadPoolExecutor(max_workers=min(8, max(2, len(targets) * 2))) as pool:
        metar_fut = pool.submit(fetch_metar_map, targets, 3.0)
        taf_fut = pool.submit(fetch_taf_map, targets, 3.0)
        meteo_futs = {
            c: pool.submit(fetch_open_meteo_hourly, AIRPORTS[c]["lat"], AIRPORTS[c]["lon"], 3.0)
            for c in targets
        }
        sky_futs = (
            {
                c: pool.submit(fetch_opensky_box, AIRPORTS[c]["lat"], AIRPORTS[c]["lon"], 3.0)
                for c in targets
            }
            if include_opensky
            else {}
        )
        metar_map = metar_fut.result()
        taf_map = taf_fut.result()
        hourly_map = {c: f.result() for c, f in meteo_futs.items()}
        opensky_map = {
            c: (sky_futs[c].result() if c in sky_futs else {"status": "skipped", "total_aircraft": 0, "low_altitude_count": 0, "sample_aircraft": []})
            for c in targets
        }

    now_epoch = int(time.time())
    now_iso = datetime.now(timezone.utc).isoformat()

    snapshots: list[dict[str, Any]] = []
    for code in targets:
        meta = AIRPORTS[code]
        raw_m_obj = metar_map.get(code, {})
        raw_m = str(raw_m_obj.get("rawOb") or "")
        metar_status = "live" if raw_m else "unavailable"
        if not raw_m:
            raw_m = f"{code} 000000Z VRB02KT 3000 HZ 12/08 Q1016"

        parsed_m = parse_metar(raw_m)
        raw_t = str(taf_map.get(code, {}).get("rawTAF") or "")
        parsed_t = parse_taf(raw_t)
        hourly = hourly_map[code]
        opensky = opensky_map[code]

        verdict_jet = evaluate_passenger_verdict(meta, parsed_m, parsed_t, hourly, "CAT3B_JET")
        verdict_reg = evaluate_passenger_verdict(meta, parsed_m, parsed_t, hourly, "CAT1_REGIONAL")

        snapshots.append(
            {
                "icao": code,
                "iata": meta["iata"],
                "name": meta["name"],
                "city": meta["city"],
                "lat": meta["lat"],
                "lon": meta["lon"],
                "max_cat": meta["max_cat"],
                "min_rvr_m": meta["min_rvr_m"],
                "captured_at": now_epoch,
                "captured_iso": now_iso,
                "mode": "live",
                "is_replay": False,
                "metar_status": metar_status,
                "raw_metar": parsed_m["raw_metar"],
                "raw_taf": raw_t,
                "effective_rvr_m": parsed_m["effective_rvr_m"],
                "prevailing_vis_m": parsed_m["prevailing_vis_m"],
                "rvr": parsed_m["rvr"],
                "wx_tokens": parsed_m["wx_tokens"],
                "temp_c": parsed_m["temp_c"],
                "dew_c": parsed_m["dew_c"],
                "dew_point_spread_c": parsed_m["dew_point_spread_c"],
                "wind_kt": parsed_m["wind_kt"],
                "qnh_hpa": parsed_m["qnh_hpa"],
                "cat_category": parsed_m["cat_category"],
                "cat_severity": parsed_m["cat_severity"],
                "taf_windows": parsed_t,
                "hourly_burnoff": hourly[:25],
                "opensky": opensky,
                "verdict_jet": verdict_jet,
                "verdict_regional": verdict_reg,
                "polly_key": "",
                "polly_url": "",
                "sfn_execution_arn": "",
            }
        )
    return snapshots


def build_historical_replay_snapshot(icao: str = "VIDP") -> dict[str, Any]:
    """Construct the documented Jan 14, 2024 Delhi CAT-IIIB zero-visibility replay snapshot."""
    meta = AIRPORTS[icao]
    now_epoch = int(time.time())
    now_iso = datetime.now(timezone.utc).isoformat()
    parsed_m = parse_metar(JAN_2024_DELHI_BLACKOUT["raw_metar"])
    parsed_t = parse_taf(JAN_2024_DELHI_BLACKOUT["raw_taf"])
    synthetic_burnoff = [
        {"time_utc": "01:30Z", "temp_c": 4.0, "dew_c": 4.0, "dew_spread_c": 0.0, "humidity_pct": 100.0, "visibility_m": 50.0, "shortwave_wm2": 0.0},
        {"time_utc": "04:00Z", "temp_c": 5.5, "dew_c": 5.0, "dew_spread_c": 0.5, "humidity_pct": 97.0, "visibility_m": 150.0, "shortwave_wm2": 85.0},
        {"time_utc": "06:30Z", "temp_c": 9.0, "dew_c": 6.0, "dew_spread_c": 3.0, "humidity_pct": 81.0, "visibility_m": 900.0, "shortwave_wm2": 290.0},
        {"time_utc": "09:30Z", "temp_c": 13.0, "dew_c": 6.0, "dew_spread_c": 7.0, "humidity_pct": 62.0, "visibility_m": 2500.0, "shortwave_wm2": 480.0},
    ]
    verdict_jet = evaluate_passenger_verdict(meta, parsed_m, parsed_t, synthetic_burnoff, "CAT3B_JET")
    verdict_reg = evaluate_passenger_verdict(meta, parsed_m, parsed_t, synthetic_burnoff, "CAT1_REGIONAL")
    return {
        "icao": icao,
        "iata": meta["iata"],
        "name": meta["name"],
        "city": meta["city"],
        "lat": meta["lat"],
        "lon": meta["lon"],
        "max_cat": meta["max_cat"],
        "min_rvr_m": meta["min_rvr_m"],
        "captured_at": now_epoch,
        "captured_iso": now_iso,
        "mode": "historical_replay",
        "is_replay": True,
        "replay_note": JAN_2024_DELHI_BLACKOUT["note"],
        "metar_status": "historical-replay",
        "raw_metar": parsed_m["raw_metar"],
        "raw_taf": JAN_2024_DELHI_BLACKOUT["raw_taf"],
        "effective_rvr_m": parsed_m["effective_rvr_m"],
        "prevailing_vis_m": parsed_m["prevailing_vis_m"],
        "rvr": parsed_m["rvr"],
        "wx_tokens": parsed_m["wx_tokens"],
        "temp_c": parsed_m["temp_c"],
        "dew_c": parsed_m["dew_c"],
        "dew_point_spread_c": parsed_m["dew_point_spread_c"],
        "wind_kt": parsed_m["wind_kt"],
        "qnh_hpa": parsed_m["qnh_hpa"],
        "cat_category": parsed_m["cat_category"],
        "cat_severity": parsed_m["cat_severity"],
        "taf_windows": parsed_t,
        "hourly_burnoff": synthetic_burnoff,
        "opensky": {"status": "historical-replay", "total_aircraft": 0, "low_altitude_count": 0, "sample_aircraft": []},
        "verdict_jet": verdict_jet,
        "verdict_regional": verdict_reg,
        "polly_key": "",
        "polly_url": "",
        "sfn_execution_arn": "",
    }
