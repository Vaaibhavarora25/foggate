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
