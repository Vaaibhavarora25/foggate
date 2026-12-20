"""Strict ICAO METAR/TAF lexer, North India CAT runway classifier, and Polly SSML builder."""

from __future__ import annotations

import re
from typing import Any

AIRPORTS: dict[str, dict[str, Any]] = {
    "VIDP": {
        "icao": "VIDP",
        "iata": "DEL",
        "name": "Indira Gandhi International",
        "city": "Delhi",
        "lat": 28.5562,
        "lon": 77.1000,
        "max_cat": "CAT-IIIB",
        "min_rvr_m": 50,
        "min_transfer_min": 45,
        "backup_flights": [
            "Next DEL wave +2h (IndiGo / Air India, ref)",
            "Afternoon clear bank +4h (ref)",
        ],
    },
    "VICG": {
        "icao": "VICG",
        "iata": "IXC",
        "name": "Shaheed Bhagat Singh Intl",
        "city": "Chandigarh",
        "lat": 30.6735,
        "lon": 76.7885,
        "max_cat": "CAT-II",
        "min_rvr_m": 300,
        "min_transfer_min": 25,
        "backup_flights": [
            "Next IXC wave +2.5h (ref)",
            "Midday bank +4h (ref)",
        ],
    },
    "VIAR": {
        "icao": "VIAR",
        "iata": "ATQ",
        "name": "Sri Guru Ram Dass Jee Intl",
        "city": "Amritsar",
        "lat": 31.7096,
        "lon": 74.7973,
        "max_cat": "CAT-IIIB",
        "min_rvr_m": 50,
        "min_transfer_min": 25,
        "backup_flights": [
            "Next ATQ wave +2.5h (ref)",
            "Evening bank +5h (ref)",
        ],
    },
    "VILK": {
        "icao": "VILK",
        "iata": "LKO",
        "name": "Chaudhary Charan Singh Intl",
        "city": "Lucknow",
        "lat": 26.7606,
        "lon": 80.8893,
        "max_cat": "CAT-IIIB",
        "min_rvr_m": 50,
        "min_transfer_min": 30,
        "backup_flights": [
            "Next LKO wave +2h (ref)",
            "Afternoon clear slot +4h (ref)",
        ],
    },
    "VIJP": {
        "icao": "VIJP",
        "iata": "JAI",
        "name": "Jaipur International",
        "city": "Jaipur",
        "lat": 26.8242,
        "lon": 75.8122,
        "max_cat": "CAT-III",
        "min_rvr_m": 175,
        "min_transfer_min": 25,
        "backup_flights": [
            "Next JAI wave +2h (ref)",
            "Late afternoon bank +4h (ref)",
        ],
    },
    "VISR": {
        "icao": "VISR",
        "iata": "SXR",
        "name": "Sheikh ul-Alam Intl",
        "city": "Srinagar",
        "lat": 33.9871,
        "lon": 74.7742,
        "max_cat": "CAT-I",
        "min_rvr_m": 550,
        "min_transfer_min": 30,
        "backup_flights": [
            "Next SXR midday wave +2h (ref)",
            "Afternoon slot +3.5h (ref)",
        ],
    },
}

CAT_SEVERITY: dict[str, int] = {
    "NORMAL": 0,
    "CAT_I": 1,
    "CAT_II": 2,
    "CAT_IIIA": 3,
    "CAT_IIIB": 4,
    "BELOW_MINIMUMS": 5,
}

_WIND_RE = re.compile(r"\b(\d{3}|VRB)(\d{2,3})(?:G(\d{2,3}))?KT\b")
_VIS_RE = re.compile(r"(?:^|\s)(\d{4})(?=\s|$)")
_RVR_RE = re.compile(r"\bR(\d{2}[LRC]?)/([MP]?)(\d{4})(?:V([MP]?)(\d{4}))?([UDN]?)\b")
_WX_RE = re.compile(r"\b(\+FG|-FG|FZFG|MIFG|BCFG|PRFG|FG|BR|HZ|SN|DZ|RA|TS)\b")
_VV_RE = re.compile(r"\bVV(\d{3}|///)(?=\s|$)")
_TEMP_RE = re.compile(r"\b(M?\d{2})/(M?\d{2})\b")
_QNH_RE = re.compile(r"\bQ(\d{4})\b")
_TAF_CHANGE_RE = re.compile(r"(?=(?:\b(?:BECMG|TEMPO|PROB\d{2}\s+TEMPO|FM)\b))")
_TAF_WIN_RE = re.compile(r"^(BECMG|TEMPO|PROB\d{2}\s+TEMPO)\s+(\d{4})/(\d{4})\s+(.*)$")


def _icao_temp_to_c(token: str) -> float:
    return -float(token[1:]) if token.startswith("M") else float(token)


def classify_rvr_category(rvr_m: int, wx_tokens: list[str] | None = None) -> str:
    """Map effective runway visibility and fog tokens into ICAO CAT tier."""
    wx = set(wx_tokens or [])
    if rvr_m < 50:
        return "BELOW_MINIMUMS"
    if rvr_m < 175:
        return "CAT_IIIB"
    if rvr_m < 300:
        return "CAT_IIIA"
    if rvr_m < 550:
        return "CAT_II"
    if rvr_m < 800 or bool(wx & {"FG", "FZFG", "MIFG", "BCFG"}):
        return "CAT_I"
    return "NORMAL"


def parse_metar(raw_metar: str) -> dict[str, Any]:
    """Deterministically lex an ICAO METAR string into runway minimums and weather metrics."""
    text = " ".join((raw_metar or "").strip().split())
    tokens = text.split()
    icao = next((t for t in tokens if len(t) == 4 and t.isalpha() and t not in {"AUTO", "CORR"}), "UNKN")

    wind_match = _WIND_RE.search(text)
    wind_dir = wind_match.group(1) if wind_match else "VRB"
    wind_kt = int(wind_match.group(2)) if wind_match else 0

    if "CAVOK" in tokens:
        vis_m = 9999
    else:
        vis_candidates = [
            int(m.group(1))
            for m in _VIS_RE.finditer(text)
            if not m.group(0).strip().endswith("Z") and int(m.group(1)) <= 9999
        ]
        # Skip QNH pressure digits if no Q prefix isn't matched (already excluded by \bQ\d{4}\b not matching bare 4 digits unless weird)
        vis_m = min(vis_candidates) if vis_candidates else 5000

    rvr_readings: list[dict[str, Any]] = []
    for m in _RVR_RE.finditer(text):
        low_m = max(0, int(m.group(3)) - (1 if m.group(2) == "M" else 0))
        high_m = int(m.group(5)) if m.group(5) else low_m
        rvr_readings.append(
            {
                "runway": m.group(1),
                "min_m": low_m,
                "max_m": high_m,
                "trend": m.group(6) or "N",
            }
        )

    wx_tokens = _WX_RE.findall(text)
    vv_match = _VV_RE.search(text)
    vertical_vis = vv_match.group(0) if vv_match else ""

    temp_match = _TEMP_RE.search(text)
    temp_c = _icao_temp_to_c(temp_match.group(1)) if temp_match else None
    dew_c = _icao_temp_to_c(temp_match.group(2)) if temp_match else None
    dpd_c = round(max(0.0, temp_c - dew_c), 1) if (temp_c is not None and dew_c is not None) else None

    qnh_match = _QNH_RE.search(text)
    qnh_hpa = int(qnh_match.group(1)) if qnh_match else None

    effective_rvr = min((r["min_m"] for r in rvr_readings), default=vis_m)
    effective_rvr = min(effective_rvr, vis_m) if rvr_readings else vis_m
    cat = classify_rvr_category(effective_rvr, wx_tokens)

    return {
        "icao": icao,
        "raw_metar": text,
        "wind_dir": wind_dir,
        "wind_kt": wind_kt,
        "prevailing_vis_m": vis_m,
        "rvr": rvr_readings,
        "effective_rvr_m": effective_rvr,
        "wx_tokens": wx_tokens,
        "vertical_vis": vertical_vis,
        "temp_c": temp_c,
        "dew_c": dew_c,
        "dew_point_spread_c": dpd_c,
        "qnh_hpa": qnh_hpa,
        "cat_category": cat,
        "cat_severity": CAT_SEVERITY[cat],
    }


def parse_taf(raw_taf: str) -> list[dict[str, Any]]:
    """Extract chronological BECMG/TEMPO forecast visibility windows from raw ICAO TAF."""
    text = " ".join((raw_taf or "").strip().split())
    if not text:
        return []

    chunks = [c.strip() for c in _TAF_CHANGE_RE.split(text) if c.strip()]
    windows: list[dict[str, Any]] = []
    for idx, chunk in enumerate(chunks):
        m = _TAF_WIN_RE.match(chunk)
        if m:
            kind, start_ddhh, end_ddhh, body = m.group(1), m.group(2), m.group(3), m.group(4)
            label = f"{start_ddhh[2:]}:00-{end_ddhh[2:]}:00Z"
        else:
            kind = "BASE"
            start_ddhh = ""
            end_ddhh = ""
            body = chunk
            w_match = re.search(r"\b(\d{4})/(\d{4})\b", chunk)
            label = f"{w_match.group(1)[2:]}:00-{w_match.group(2)[2:]}:00Z" if w_match else "CURRENT"
            # Strip station/issue prefix before period token for visibility search
            if w_match:
                body = chunk[w_match.end():].strip()

        vis_match = re.search(r"\b(\d{4})\b", body)
        vis_m = 9999 if "CAVOK" in body else (int(vis_match.group(1)) if vis_match else 5000)
        wx_tokens = _WX_RE.findall(body)
        vv_match = _VV_RE.search(body)
        cat = classify_rvr_category(vis_m, wx_tokens)

        windows.append(
            {
                "index": idx,
                "kind": kind,
                "window_utc": label,
                "start_ddhh": start_ddhh,
                "end_ddhh": end_ddhh,
                "vis_m": vis_m,
                "wx_tokens": wx_tokens,
                "vertical_vis": vv_match.group(0) if vv_match else "",
                "cat_category": cat,
                "cat_severity": CAT_SEVERITY[cat],
                "raw_segment": chunk,
            }
        )
    return windows


def evaluate_passenger_verdict(
    airport_meta: dict[str, Any],
    metar: dict[str, Any],
    taf_windows: list[dict[str, Any]],
    hourly_burnoff: list[dict[str, Any]],
    aircraft_tier: str = "CAT3B_JET",
) -> dict[str, Any]:
    """Compute actionable passenger go/delay/rebook verdict and estimated fog burn-off window."""
    rvr_m = int(metar.get("effective_rvr_m", 5000))
    cat = str(metar.get("cat_category", "NORMAL"))
    hub_min_rvr = int(airport_meta.get("min_rvr_m", 50))
    worst_taf = max(taf_windows, key=lambda w: w["cat_severity"], default=None)

    # Regional turboprops (ATR-72 / Q400) or non-CAT-IIIB hubs are constrained at CAT-I (~550m)
    required_rvr = 550 if aircraft_tier == "CAT1_REGIONAL" else max(hub_min_rvr, 175 if aircraft_tier == "CAT3A" else 50)
    if aircraft_tier == "CAT3B_JET":
        required_rvr = max(hub_min_rvr, 50)

    # Find first burn-off hour from Open-Meteo where shortwave > 180 W/m2 & visibility >= 800m
    burnoff_utc = None
    for row in hourly_burnoff:
        if float(row.get("visibility_m", 0)) >= 800 and float(row.get("shortwave_wm2", 0)) >= 120:
            burnoff_utc = row.get("time_utc")
            break

    if rvr_m < required_rvr:
        verdict = "HIGH_DIVERSION_RISK"
        cab_advice = "Hold leaving for terminal; diversions or ground stops likely under current runway minimums."
    elif cat in ("CAT_II", "CAT_IIIA", "CAT_IIIB") or (worst_taf and worst_taf["cat_severity"] >= 3):
        verdict = "HOLD_CAB_ADVISORY"
        if rvr_m >= required_rvr and worst_taf and worst_taf["cat_severity"] >= 3:
            cab_advice = (
                f"Currently {rvr_m}m, but TAF forecasts {worst_taf['cat_category']} "
                f"({worst_taf['vis_m']}m) during {worst_taf['window_utc']}. Expect single-stream LVO queues."
            )
        else:
            cab_advice = "Low Visibility Procedures active. Expect 45-90m departure spacing delays."
    else:
        verdict = "ON_TIME"
        cab_advice = "Runway visibility supports normal approaches and departures."

    return {
        "verdict": verdict,
        "aircraft_tier": aircraft_tier,
        "required_rvr_m": required_rvr,
        "current_rvr_m": rvr_m,
        "worst_taf_cat": worst_taf["cat_category"] if worst_taf else cat,
        "worst_taf_window_utc": worst_taf["window_utc"] if worst_taf else "",
        "estimated_burnoff_utc": burnoff_utc or "",
        "cab_advice": cab_advice,
    }


VERDICT_SEVERITY: dict[str, int] = {
    "ON_TIME": 0,
    "HOLD_CAB_ADVISORY": 1,
    "HIGH_DIVERSION_RISK": 2,
}


def _fmt_vis_short(meters: int) -> str:
    return f"{meters / 1000:.1f} km" if meters >= 1000 else f"{meters} m"


def _snapshot_verdict(snap: dict[str, Any], aircraft_tier: str) -> dict[str, Any]:
    key = "verdict_regional" if aircraft_tier == "CAT1_REGIONAL" else "verdict_jet"
    existing = snap.get(key)
    if isinstance(existing, dict) and existing.get("verdict"):
        return existing
    icao = str(snap.get("icao", "VIDP"))
    meta = AIRPORTS.get(icao, {"min_rvr_m": snap.get("min_rvr_m", 50)})
    return evaluate_passenger_verdict(
        meta,
        snap,
        snap.get("taf_windows") or [],
        snap.get("hourly_burnoff") or [],
        aircraft_tier=aircraft_tier,
    )


def evaluate_flight_connection(
    origin_snap: dict[str, Any],
    dest_snap: dict[str, Any],
    aircraft_tier: str = "CAT3B_JET",
    layover_min: int = 90,
    reported_delay_min: int = 0,
    data_age_min: int = 15,
) -> dict[str, Any]:
    """Evaluate a connecting flight layover at the destination hub under fog holds and patchy updates."""
    orig_v = _snapshot_verdict(origin_snap, aircraft_tier)
    dest_v = _snapshot_verdict(dest_snap, aircraft_tier)

    orig_icao = str(origin_snap.get("icao", ""))
    dest_icao = str(dest_snap.get("icao", ""))
    orig_meta = AIRPORTS.get(orig_icao, {})
    dest_meta = AIRPORTS.get(dest_icao, {})
    orig_iata = str(origin_snap.get("iata") or orig_meta.get("iata", orig_icao))
    dest_iata = str(dest_snap.get("iata") or dest_meta.get("iata", dest_icao))
    dest_city = str(dest_snap.get("city") or dest_meta.get("city", dest_icao))

    orig_vis = int(origin_snap.get("effective_rvr_m", orig_v.get("current_rvr_m", 5000)))
    dest_vis = int(dest_snap.get("effective_rvr_m", dest_v.get("current_rvr_m", 5000)))
    orig_req = int(orig_v.get("required_rvr_m", 50))
    dest_req = int(dest_v.get("required_rvr_m", 50))
    effective_vis_m = min(orig_vis, dest_vis)

    below_min = orig_vis < orig_req or dest_vis < dest_req or orig_vis <= 120 or dest_vis <= 120
    if below_min:
        fog_delay_min = 90
        delay_reason = "Below-minimum fog ground hold"
    elif effective_vis_m < 800:
        fog_delay_min = 40
        delay_reason = "Low-visibility spacing queues"
    else:
        fog_delay_min = 0
        delay_reason = "Normal runway spacing"

    reported = max(0, min(240, int(reported_delay_min)))
    estimated_delay_min = max(fog_delay_min, reported)
    if reported > fog_delay_min:
        delay_source = "reported"
        delay_label = "reported delay"
    elif fog_delay_min > 0:
        delay_source = "fog"
        delay_label = "fog delay"
    else:
        delay_source = "none"
        delay_label = "fog delay"

    layover = max(20, min(360, int(layover_min)))
    age = max(0, min(180, int(data_age_min)))
    terminal_transfer_min = int(dest_meta.get("min_transfer_min", 35))
    patchy_update_buffer_min = min(25, max(5, int(age // 3)))
    effective_margin_min = layover - estimated_delay_min - terminal_transfer_min - patchy_update_buffer_min
    backup_flights = list(dest_meta.get("backup_flights") or [])
    backup_str = " · ".join(backup_flights[:2]) if backup_flights else f"Next {dest_iata} wave (+2h, ref)"

    if age >= 60:
        alert_confidence = "LOW (STALE FEED)"
    elif age >= 20:
        alert_confidence = "MEDIUM"
    else:
        alert_confidence = "HIGH (LIVE FEED)"

    alert_decision_reason = (
        f"{layover}m layover - {estimated_delay_min}m {delay_label} - "
        f"{terminal_transfer_min}m {dest_iata} gate walk - "
        f"{patchy_update_buffer_min}m update buffer = {effective_margin_min:+d}m margin"
    )

    if effective_margin_min < 0:
        connection_status = "LIKELY_MISSED"
        should_alert = True
        alert_action = "REBOOK_NOW"
        alert_policy_summary = (
            f"Fire alert ({alert_action}): margin {effective_margin_min:+d}m after "
            f"{patchy_update_buffer_min}m uncertainty buffer ({alert_confidence})."
        )
        headline = f"Likely to miss your connection at {dest_city}."
        advice = f"{delay_reason} (~{estimated_delay_min}m delay). Next flights from {dest_city}: {backup_str}."
    elif effective_margin_min < 15:
        connection_status = "AT_RISK"
        should_alert = True
        alert_action = "WARN_EARLY"
        alert_policy_summary = (
            f"Fire warning ({alert_action}): tight {effective_margin_min:+d}m margin under "
            f"{patchy_update_buffer_min}m uncertainty buffer ({alert_confidence})."
        )
        headline = f"Tight layover - only {effective_margin_min} mins to spare."
        advice = f"{delay_reason}. Backup flights from {dest_city}: {backup_str}."
    else:
        connection_status = "SAFE"
        should_alert = False
        alert_action = "HOLD_SILENT"
        alert_policy_summary = (
            f"Stay silent ({alert_action}): {effective_margin_min:+d}m margin clears "
            f"15m threshold ({alert_confidence})."
        )
        headline = f"You're good to make your {dest_city} layover."
        advice = (
            f"{orig_iata} -> {dest_iata} ({_fmt_vis_short(effective_vis_m)}). "
            f"Leaves about {effective_margin_min} mins to spare at {dest_city}."
        )

    return {
        "mode": "flight_connection",
        "origin_icao": orig_icao,
        "dest_icao": dest_icao,
        "origin_iata": orig_iata,
        "dest_iata": dest_iata,
        "transfer_iata": dest_iata,
        "transfer_city": dest_city,
        "effective_vis_m": effective_vis_m,
        "fog_delay_min": fog_delay_min,
        "reported_delay_min": reported,
        "estimated_delay_min": estimated_delay_min,
        "delay_source": delay_source,
        "scheduled_layover_min": layover,
        "terminal_transfer_min": terminal_transfer_min,
        "data_age_min": age,
        "patchy_update_buffer_min": patchy_update_buffer_min,
        "effective_margin_min": effective_margin_min,
        "connection_status": connection_status,
        "should_alert": should_alert,
        "alert_action": alert_action,
        "alert_confidence": alert_confidence,
        "alert_policy_summary": alert_policy_summary,
        "alert_decision_reason": alert_decision_reason,
        "backup_flights": backup_flights,
        "headline": headline,
        "advice": advice,
    }


def evaluate_route_verdict(
    origin_snap: dict[str, Any],
    dest_snap: dict[str, Any],
    aircraft_tier: str = "CAT3B_JET",
    layover_min: int | None = None,
    reported_delay_min: int = 0,
    data_age_min: int = 15,
) -> dict[str, Any]:
    """Compute worst-case corridor verdict across Origin and Destination runways."""
    orig_v = _snapshot_verdict(origin_snap, aircraft_tier)
    dest_v = _snapshot_verdict(dest_snap, aircraft_tier)

    orig_sev = VERDICT_SEVERITY.get(str(orig_v.get("verdict", "ON_TIME")), 0)
    dest_sev = VERDICT_SEVERITY.get(str(dest_v.get("verdict", "ON_TIME")), 0)
    worst_sev = max(orig_sev, dest_sev)

    orig_icao = str(origin_snap.get("icao", ""))
    dest_icao = str(dest_snap.get("icao", ""))
    orig_iata = str(origin_snap.get("iata") or AIRPORTS.get(orig_icao, {}).get("iata", orig_icao))
    dest_iata = str(dest_snap.get("iata") or AIRPORTS.get(dest_icao, {}).get("iata", dest_icao))
    orig_city = str(origin_snap.get("city") or AIRPORTS.get(orig_icao, {}).get("city", orig_icao))
    dest_city = str(dest_snap.get("city") or AIRPORTS.get(dest_icao, {}).get("city", dest_icao))

    orig_rvr = int(origin_snap.get("effective_rvr_m", orig_v.get("current_rvr_m", 5000)))
    dest_rvr = int(dest_snap.get("effective_rvr_m", dest_v.get("current_rvr_m", 5000)))
    orig_req = int(orig_v.get("required_rvr_m", 50))
    dest_req = int(dest_v.get("required_rvr_m", 50))

    if worst_sev == 0:
        verdict = "ON_TIME"
        bottleneck = "NONE"
        bottleneck_icao = ""
        route_headline = "Both ends clear - leave on time."
        route_advice = (
            f"{orig_city} ({orig_iata}) is {_fmt_vis_short(orig_rvr)} and "
            f"{dest_city} ({dest_iata}) is {_fmt_vis_short(dest_rvr)}. "
            "Runway weather supports normal departures."
        )
    elif orig_sev == dest_sev:
        verdict = str(orig_v["verdict"])
        bottleneck = "BOTH"
        bottleneck_icao = orig_icao
        if verdict == "HIGH_DIVERSION_RISK":
            route_headline = f"Hold your cab - {orig_iata} & {dest_iata} fogged out."
            route_advice = (
                f"Both {orig_city} ({_fmt_vis_short(orig_rvr)}, min {orig_req} m) and "
                f"{dest_city} ({_fmt_vis_short(dest_rvr)}, min {dest_req} m) are below minimums."
            )
        else:
            route_headline = f"Leave early - fog queues at {orig_iata} & {dest_iata}."
            route_advice = (
                f"Both {orig_city} ({_fmt_vis_short(orig_rvr)}) and "
                f"{dest_city} ({_fmt_vis_short(dest_rvr)}) are in low-visibility procedures."
            )
    elif orig_sev > dest_sev:
        verdict = str(orig_v["verdict"])
        bottleneck = "ORIGIN"
        bottleneck_icao = orig_icao
        if verdict == "HIGH_DIVERSION_RISK":
            route_headline = f"Hold your cab - {orig_city} ({orig_iata}) is fogged out."
            route_advice = (
                f"{dest_city} ({dest_iata}) is {_fmt_vis_short(dest_rvr)}, but your origin "
                f"{orig_city} is down to {_fmt_vis_short(orig_rvr)} (min {orig_req} m). "
                f"Expect departure holds at {orig_iata}."
            )
        else:
            route_headline = f"Slow queues at {orig_city} ({orig_iata})."
            route_advice = (
                f"{dest_city} ({dest_iata}) is {_fmt_vis_short(dest_rvr)}, while "
                f"{orig_city} is at {_fmt_vis_short(orig_rvr)} under low-visibility procedures."
            )
    else:
        verdict = str(dest_v["verdict"])
        bottleneck = "DESTINATION"
        bottleneck_icao = dest_icao
        if verdict == "HIGH_DIVERSION_RISK":
            route_headline = f"Hold your cab - {dest_city} ({dest_iata}) is fogged out."
            route_advice = (
                f"{orig_city} is clear ({_fmt_vis_short(orig_rvr)}), but your destination "
                f"{dest_city} is down to {_fmt_vis_short(dest_rvr)} (min {dest_req} m). "
                f"Expect a ground hold at {orig_iata}."
            )
        else:
            route_headline = f"Fog queues building at {dest_city} ({dest_iata})."
            route_advice = (
                f"{orig_city} ({orig_iata}) is {_fmt_vis_short(orig_rvr)}, while your destination "
                f"{dest_city} is at {_fmt_vis_short(dest_rvr)} under low-visibility procedures."
            )

    result: dict[str, Any] = {
        "verdict": verdict,
        "aircraft_tier": aircraft_tier,
        "bottleneck": bottleneck,
        "bottleneck_icao": bottleneck_icao,
        "effective_route_rvr_m": min(orig_rvr, dest_rvr),
        "route_headline": route_headline,
        "route_advice": route_advice,
        "origin": {
            "icao": orig_icao,
            "iata": orig_iata,
            "city": orig_city,
            "effective_rvr_m": orig_rvr,
            "required_rvr_m": orig_req,
            "cat_category": str(origin_snap.get("cat_category", "NORMAL")),
            "verdict": str(orig_v.get("verdict", "ON_TIME")),
        },
        "destination": {
            "icao": dest_icao,
            "iata": dest_iata,
            "city": dest_city,
            "effective_rvr_m": dest_rvr,
            "required_rvr_m": dest_req,
            "cat_category": str(dest_snap.get("cat_category", "NORMAL")),
            "verdict": str(dest_v.get("verdict", "ON_TIME")),
        },
    }
    if layover_min is not None:
        result["connection"] = evaluate_flight_connection(
            origin_snap,
            dest_snap,
            aircraft_tier=aircraft_tier,
            layover_min=layover_min,
            reported_delay_min=reported_delay_min,
            data_age_min=data_age_min,
        )
    return result


RAIL_STATIONS: dict[str, dict[str, Any]] = {
    "VIDP": {
        "station_code": "NDLS",
        "station_name": "New Delhi",
        "platforms": 16,
        "platform_transfer_min": 18,
        "backup_services": [
            "12004 Swarna Shatabdi (+2h, ref)",
            "22436 Vande Bharat Exp (+3h, ref)",
        ],
        "next_services": "12004 Swarna Shatabdi or 22436 Vande Bharat (+2-3h, ref schedule)",
    },
    "VICG": {
        "station_code": "CDG",
        "station_name": "Chandigarh Jn",
        "platforms": 6,
        "platform_transfer_min": 8,
        "backup_services": [
            "12012 Kalka Shatabdi (+2h, ref)",
            "12058 Jan Shatabdi (+3h, ref)",
        ],
        "next_services": "12012 Kalka Shatabdi or 12058 Jan Shatabdi (+2-3h, ref schedule)",
    },
    "VIAR": {
        "station_code": "ASR",
        "station_name": "Amritsar Jn",
        "platforms": 7,
        "platform_transfer_min": 10,
        "backup_services": [
            "12030 Swarna Shatabdi (+2h, ref)",
            "12498 Shan-e-Punjab (+3h, ref)",
        ],
        "next_services": "12030 Swarna Shatabdi or 12498 Shan-e-Punjab (+2-3h, ref schedule)",
    },
    "VILK": {
        "station_code": "LKO",
        "station_name": "Lucknow NR",
        "platforms": 9,
        "platform_transfer_min": 12,
        "backup_services": [
            "82502 Tejas Express (+2h, ref)",
            "12420 Gomti Express (+3h, ref)",
        ],
        "next_services": "82502 Tejas Express or 12420 Gomti Express (+2-3h, ref schedule)",
    },
    "VIJP": {
        "station_code": "JP",
        "station_name": "Jaipur Jn",
        "platforms": 7,
        "platform_transfer_min": 10,
        "backup_services": [
            "12016 Ajmer Shatabdi (+2h, ref)",
            "12986 Double Decker (+3h, ref)",
        ],
        "next_services": "12016 Ajmer Shatabdi or 12986 Double Decker (+2-3h, ref schedule)",
    },
    "VISR": {
        "station_code": "JAT",
        "station_name": "Jammu Tawi",
        "platforms": 3,
        "platform_transfer_min": 10,
        "backup_services": [
            "22440 Katra Vande Bharat (+3h, ref)",
            "12426 Jammu Rajdhani (+4h, ref)",
        ],
        "next_services": "22440 Katra Vande Bharat or 12426 Jammu Rajdhani (+3-4h, ref schedule)",
    },
}

RAIL_HUBS: dict[str, dict[str, Any]] = {
    "NDLS": {
        "station_code": "NDLS",
        "station_name": "New Delhi",
        "city": "New Delhi",
        "short_label": "New Delhi",
        "lat": 28.6429,
        "lon": 77.2191,
        "metar_icao": "VIDP",
        "platforms": 16,
        "platform_transfer_min": 18,
        "backup_services": [
            "12004 Swarna Shatabdi (+2h, ref)",
            "22436 Vande Bharat Exp (+3h, ref)",
        ],
        "next_services": "12004 Swarna Shatabdi or 22436 Vande Bharat (+2-3h, ref schedule)",
    },
    "CNB": {
        "station_code": "CNB",
        "station_name": "Kanpur Central",
        "city": "Kanpur",
        "short_label": "Kanpur",
        "lat": 26.4539,
        "lon": 80.3510,
        "metar_icao": "",
        "platforms": 10,
        "platform_transfer_min": 14,
        "backup_services": [
            "12302 Howrah Rajdhani (+2h, ref)",
            "12418 Prayagraj Exp (+3h, ref)",
        ],
        "next_services": "12302 Howrah Rajdhani or 12418 Prayagraj Exp (+2-3h, ref schedule)",
    },
    "PRYJ": {
        "station_code": "PRYJ",
        "station_name": "Prayagraj Jn",
        "city": "Prayagraj",
        "short_label": "Prayagraj",
        "lat": 25.4448,
        "lon": 81.8295,
        "metar_icao": "",
        "platforms": 10,
        "platform_transfer_min": 14,
        "backup_services": [
            "22436 Varanasi Vande Bharat (+2h, ref)",
            "12310 Rajdhani Exp (+3h, ref)",
        ],
        "next_services": "22436 Vande Bharat or 12310 Rajdhani Exp (+2-3h, ref schedule)",
    },
    "UMB": {
        "station_code": "UMB",
        "station_name": "Ambala Cantt",
        "city": "Ambala",
        "short_label": "Ambala",
        "lat": 30.3372,
        "lon": 76.8286,
        "metar_icao": "VICG",
        "platforms": 7,
        "platform_transfer_min": 11,
        "backup_services": [
            "12012 Kalka Shatabdi (+2h, ref)",
            "12058 Jan Shatabdi (+3h, ref)",
        ],
        "next_services": "12012 Kalka Shatabdi or 12058 Jan Shatabdi (+2-3h, ref schedule)",
    },
    "LKO": {
        "station_code": "LKO",
        "station_name": "Lucknow NR",
        "city": "Lucknow",
        "short_label": "Lucknow",
        "lat": 26.8318,
        "lon": 80.9191,
        "metar_icao": "VILK",
        "platforms": 9,
        "platform_transfer_min": 12,
        "backup_services": [
            "82502 Tejas Express (+2h, ref)",
            "12420 Gomti Express (+3h, ref)",
        ],
        "next_services": "82502 Tejas Express or 12420 Gomti Express (+2-3h, ref schedule)",
    },
    "PNBE": {
        "station_code": "PNBE",
        "station_name": "Patna Jn",
        "city": "Patna",
        "short_label": "Patna",
        "lat": 25.6030,
        "lon": 85.1376,
        "metar_icao": "VEPT",
        "platforms": 10,
        "platform_transfer_min": 14,
        "backup_services": [
            "12394 Sampoorna Kranti (+2h, ref)",
            "12310 Tejas Rajdhani (+3h, ref)",
        ],
        "next_services": "12394 Sampoorna Kranti or 12310 Tejas Rajdhani (+2-3h, ref schedule)",
    },
    "AGC": {
        "station_code": "AGC",
        "station_name": "Agra Cantt",
        "city": "Agra",
        "short_label": "Agra",
        "lat": 27.1578,
        "lon": 77.9904,
        "metar_icao": "VIAG",
        "platforms": 6,
        "platform_transfer_min": 10,
        "backup_services": [
            "12050 Gatimaan Express (+2h, ref)",
            "20172 Vande Bharat (+3h, ref)",
        ],
        "next_services": "12050 Gatimaan Express or 20172 Vande Bharat (+2-3h, ref schedule)",
    },
    "ASR": {
        "station_code": "ASR",
        "station_name": "Amritsar Jn",
        "city": "Amritsar",
        "short_label": "Amritsar",
        "lat": 31.6331,
        "lon": 74.8672,
        "metar_icao": "VIAR",
        "platforms": 7,
        "platform_transfer_min": 10,
        "backup_services": [
            "12030 Swarna Shatabdi (+2h, ref)",
            "12498 Shan-e-Punjab (+3h, ref)",
        ],
        "next_services": "12030 Swarna Shatabdi or 12498 Shan-e-Punjab (+2-3h, ref schedule)",
    },
    "JP": {
        "station_code": "JP",
        "station_name": "Jaipur Jn",
        "city": "Jaipur",
        "short_label": "Jaipur",
        "lat": 26.9196,
        "lon": 75.7878,
        "metar_icao": "VIJP",
        "platforms": 7,
        "platform_transfer_min": 10,
        "backup_services": [
            "12016 Ajmer Shatabdi (+2h, ref)",
            "12986 Double Decker (+3h, ref)",
        ],
        "next_services": "12016 Ajmer Shatabdi or 12986 Double Decker (+2-3h, ref schedule)",
    },
    "JAT": {
        "station_code": "JAT",
        "station_name": "Jammu Tawi",
        "city": "Jammu",
        "short_label": "Jammu",
        "lat": 32.7066,
        "lon": 74.8805,
        "metar_icao": "VIJU",
        "platforms": 3,
        "platform_transfer_min": 10,
        "backup_services": [
            "22440 Katra Vande Bharat (+3h, ref)",
            "12426 Jammu Rajdhani (+4h, ref)",
        ],
        "next_services": "22440 Katra Vande Bharat or 12426 Jammu Rajdhani (+3-4h, ref schedule)",
    },
}

ICAO_TO_RAIL_CODE: dict[str, str] = {
    "VIDP": "NDLS",
    "VICG": "UMB",
    "VIAR": "ASR",
    "VILK": "LKO",
    "VIJP": "JP",
    "VISR": "JAT",
    "VIJU": "JAT",
    "VIAG": "AGC",
    "VEPT": "PNBE",
}


def _resolve_rail_meta(snap: dict[str, Any] | None) -> dict[str, Any] | None:
    if not snap:
        return None
    station_code = str(snap.get("station_code") or "").upper().strip()
    if station_code and station_code in RAIL_HUBS:
        return RAIL_HUBS[station_code]
    icao = str(snap.get("icao") or "").upper().strip()
    if icao in RAIL_STATIONS:
        return RAIL_STATIONS[icao]
    if icao in RAIL_HUBS:
        return RAIL_HUBS[icao]
    mapped = ICAO_TO_RAIL_CODE.get(icao)
    if mapped and mapped in RAIL_HUBS:
        return RAIL_HUBS[mapped]
    return None


def evaluate_rail_connection(
    origin_snap: dict[str, Any],
    dest_snap: dict[str, Any] | None = None,
    scheduled_layover_min: int = 45,
    data_age_min: int = 15,
    reported_delay_min: int = 0,
) -> dict[str, Any]:
    """Evaluate two-leg rail connection risk under winter fog speed caps and patchy updates."""
    orig_rail = _resolve_rail_meta(origin_snap) or RAIL_HUBS["NDLS"]
    orig_icao = str(origin_snap.get("icao") or orig_rail.get("metar_icao") or orig_rail["station_code"])
    dest_rail = _resolve_rail_meta(dest_snap) if dest_snap else None
    dest_icao = str(dest_snap.get("icao") or "") if dest_snap else ""

    orig_vis = int(origin_snap.get("effective_rvr_m", 3000))
    dest_vis = int(dest_snap.get("effective_rvr_m", orig_vis)) if dest_snap else orig_vis
    effective_vis_m = min(orig_vis, dest_vis)

    if effective_vis_m >= 800:
        speed_cap_kmh = 110
        fog_delay_min = 0
        speed_reason = "Normal express speed"
    elif effective_vis_m >= 200:
        speed_cap_kmh = 75
        fog_delay_min = 40
        speed_reason = "Fog caution speed cap (75 km/h)"
    else:
        speed_cap_kmh = 50
        fog_delay_min = 110
        speed_reason = "Dense fog speed cap (50 km/h) + signal holds"

    reported = max(0, min(240, int(reported_delay_min)))
    estimated_delay_min = max(fog_delay_min, reported)
    if reported > fog_delay_min:
        delay_source = "reported"
        delay_label = "reported delay"
        if fog_delay_min == 0:
            speed_reason = f"First train running {reported} mins late"
    elif fog_delay_min > 0:
        delay_source = "fog"
        delay_label = "fog delay"
    else:
        delay_source = "none"
        delay_label = "fog delay"

    layover = max(15, min(240, int(scheduled_layover_min)))
    age = max(0, min(180, int(data_age_min)))
    is_two_leg = bool(dest_rail and dest_rail["station_code"] != orig_rail["station_code"])
    # Physical platform transfer happens at the junction station (dest_snap when two-leg is selected)
    transfer_rail = dest_rail if is_two_leg else orig_rail
    transfer_code = str(transfer_rail["station_code"])
    transfer_name = str(transfer_rail["station_name"])
    platform_transfer_min = int(transfer_rail["platform_transfer_min"])
    platforms = int(transfer_rail["platforms"])
    backup_services = list(transfer_rail.get("backup_services") or [])
    # Buffer expands when station weather/position updates are stale/patchy
    patchy_update_buffer_min = min(25, max(5, int(age // 3)))
    effective_margin_min = layover - estimated_delay_min - platform_transfer_min - patchy_update_buffer_min

    route_code = (
        f"{orig_rail['station_code']} -> {dest_rail['station_code']}"
        if is_two_leg
        else orig_rail["station_code"]
    )
    alert_decision_reason = (
        f"{layover}m transfer - {estimated_delay_min}m {delay_label} - "
        f"{platform_transfer_min}m {transfer_code} walk - "
        f"{patchy_update_buffer_min}m update buffer = {effective_margin_min:+d}m margin"
    )

    backup_str = " · ".join(backup_services[:2]) if backup_services else str(transfer_rail["next_services"])
    if age >= 60:
        alert_confidence = "LOW (STALE FEED)"
    elif age >= 20:
        alert_confidence = "MEDIUM"
    else:
        alert_confidence = "HIGH (LIVE FEED)"

    if effective_margin_min < 0:
        connection_status = "LIKELY_MISSED"
        should_alert = True
        alert_action = "REBOOK_NOW"
        alert_policy_summary = (
            f"Fire alert ({alert_action}): margin {effective_margin_min:+d}m after "
            f"{patchy_update_buffer_min}m uncertainty buffer ({alert_confidence})."
        )
        headline = f"Likely to miss your connection at {transfer_name}."
        delay_note = "" if delay_source == "reported" and fog_delay_min == 0 else f", ~{estimated_delay_min}m delay"
        clean_reason = speed_reason.replace(" (", " ").replace(")", "") if delay_note else speed_reason
        advice = f"{clean_reason}{delay_note}. Next trains from {transfer_name}: {backup_str}."
    elif effective_margin_min < 15:
        connection_status = "AT_RISK"
        should_alert = True
        alert_action = "WARN_EARLY"
        alert_policy_summary = (
            f"Fire warning ({alert_action}): tight {effective_margin_min:+d}m margin under "
            f"{patchy_update_buffer_min}m uncertainty buffer ({alert_confidence})."
        )
        headline = f"Tight connection - only {effective_margin_min} mins to spare."
        advice = f"{speed_reason}. Backup trains from {transfer_name}: {backup_str}."
    else:
        connection_status = "SAFE"
        should_alert = False
        alert_action = "HOLD_SILENT"
        alert_policy_summary = (
            f"Stay silent ({alert_action}): {effective_margin_min:+d}m margin clears "
            f"15m threshold ({alert_confidence})."
        )
        headline = "You're good to make your connection."
        advice = f"{route_code} ({_fmt_vis_short(effective_vis_m)}) · {speed_cap_kmh} km/h max express speed."

    briefing_text = (
        f"FogGate rail alert for {transfer_name} ({transfer_code}). "
        f"{headline} {alert_decision_reason}. "
        f"{orig_rail['station_name']} route par drishyata {_fmt_vis_short(effective_vis_m)} hai, "
        f"max raftaar {speed_cap_kmh} kilometer prati ghanta. "
        f"Kripya platform time check karke hi niklein."
    )

    return {
        "mode": "rail",
        "origin_icao": orig_icao,
        "dest_icao": dest_icao,
        "station_code": orig_rail["station_code"],
        "station_name": orig_rail["station_name"],
        "dest_station_code": dest_rail["station_code"] if dest_rail else "",
        "dest_station_name": dest_rail["station_name"] if dest_rail else "",
        "transfer_station_code": transfer_code,
        "transfer_station_name": transfer_name,
        "platforms": platforms,
        "effective_vis_m": effective_vis_m,
        "speed_cap_kmh": speed_cap_kmh,
        "fog_delay_min": fog_delay_min,
        "reported_delay_min": reported,
        "delay_source": delay_source,
        "estimated_delay_min": estimated_delay_min,
        "scheduled_layover_min": layover,
        "platform_transfer_min": platform_transfer_min,
        "data_age_min": age,
        "patchy_update_buffer_min": patchy_update_buffer_min,
        "effective_margin_min": effective_margin_min,
        "connection_status": connection_status,
        "should_alert": should_alert,
        "alert_action": alert_action,
        "alert_confidence": alert_confidence,
        "alert_policy_summary": alert_policy_summary,
        "next_service": transfer_rail["next_services"],
        "backup_services": backup_services,
        "data_source": str(origin_snap.get("data_source") or "aviationweather.gov"),
        "alert_decision_reason": alert_decision_reason,
        "briefing_text": briefing_text,
        "headline": headline,
        "advice": advice,
    }


def build_bilingual_ssml(snapshot: dict[str, Any]) -> str:
    """Create crisp English+Hindi SSML for Amazon Polly Aditi."""
    iata = snapshot.get("iata", snapshot.get("icao", "DEL"))
    city = snapshot.get("city", "Delhi")
    cat = snapshot.get("cat_category", "NORMAL").replace("_", " ")
    rvr = int(snapshot.get("effective_rvr_m", 5000))
    verdict = snapshot.get("verdict_jet", {}).get("verdict", "ON_TIME").replace("_", " ")
    mode_tag = "Historical replay briefing. " if snapshot.get("is_replay") else ""
    worst_win = snapshot.get("verdict_jet", {}).get("worst_taf_window_utc", "")

    taf_clause = f" Forecast dip expected around {worst_win} UTC." if worst_win and cat != "BELOW MINIMUMS" else ""
    text = (
        f"<speak>{mode_tag}"
        f"FogGate alert for {city} airport, {iata}. "
        f"<break time=\"200ms\"/> "
        f"Current status is {cat} with {rvr} meters runway visibility. "
        f"Passenger verdict: {verdict}.{taf_clause} "
        f"<break time=\"250ms\"/> "
        f"{city} hawai adde par abhi drishyata {rvr} meter hai. "
        f"Kripya flight status verify karke hi ghar se niklein."
        f"</speak>"
    )
    return text


def build_bilingual_plain_text(snapshot: dict[str, Any]) -> str:
    """Return plain-text version of the bilingual advisory for local browser speech fallback."""
    ssml = build_bilingual_ssml(snapshot)
    stripped = re.sub(r"<[^>]+>", " ", ssml)
    return re.sub(r"\s+", " ", stripped).strip()
