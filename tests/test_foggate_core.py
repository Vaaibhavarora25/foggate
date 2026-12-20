"""Unit tests for ICAO METAR/TAF lexer, verdicts, replay builder, and fenced store."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from foggate.feeds import build_historical_replay_snapshot
from foggate.icao_parser import (
    AIRPORTS,
    build_bilingual_plain_text,
    build_bilingual_ssml,
    evaluate_flight_connection,
    evaluate_passenger_verdict,
    evaluate_rail_connection,
    evaluate_route_verdict,
    parse_metar,
    parse_taf,
)
from foggate.store import DuplicateWatchError, LocalFogStore, TransitionConflictError


def test_parse_metar_cat3b_rvr_and_ssml() -> None:
    raw = "VIDP 140130Z 00000KT 0050 R28/0075U R29/0100N FG VV/// 04/04 Q1018 NOSIG"
    parsed = parse_metar(raw)
    assert parsed["icao"] == "VIDP"
    assert parsed["effective_rvr_m"] == 50
    assert parsed["cat_category"] == "CAT_IIIB"
    assert parsed["dew_point_spread_c"] == 0.0
    assert len(parsed["rvr"]) == 2
    assert parsed["rvr"][0]["runway"] == "28"
    assert parsed["rvr"][0]["trend"] == "U"
    assert parsed["vertical_vis"] == "VV///"


@pytest.mark.parametrize(
    ("raw_metar", "expected_rvr", "expected_cat", "expected_vv"),
    [
        ("VIDP 140200Z 00000KT 0050 R28/M0050N FG VV/// 03/03 Q1018", 49, "BELOW_MINIMUMS", "VV///"),
        ("VIDP 140200Z 00000KT 0050 R28/0050U FG VV001 04/04 Q1018", 50, "CAT_IIIB", "VV001"),
        ("VIAR 140230Z 02003KT 0200 R34/0200N FG 05/05 Q1017", 200, "CAT_IIIA", ""),
        ("VILK 140300Z 01004KT 0400 R27/0400D FG 06/06 Q1016", 400, "CAT_II", ""),
        ("VICG 140400Z 34005KT 0700 FG 07/06 Q1016", 700, "CAT_I", ""),
        ("VIJP 171000Z 29008KT CAVOK 22/05 Q1015 NOSIG", 9999, "NORMAL", ""),
    ],
)
def test_parse_metar_rvr_boundaries(
    raw_metar: str, expected_rvr: int, expected_cat: str, expected_vv: str
) -> None:
    parsed = parse_metar(raw_metar)
    assert parsed["effective_rvr_m"] == expected_rvr
    assert parsed["cat_category"] == expected_cat
    assert parsed["vertical_vis"] == expected_vv


def test_parse_metar_subzero_srinagar() -> None:
    parsed = parse_metar("VISR 180100Z 00000KT 0300 FZFG VV002 M02/M02 Q1022")
    assert parsed["icao"] == "VISR"
    assert parsed["temp_c"] == -2.0
    assert parsed["dew_c"] == -2.0
    assert parsed["dew_point_spread_c"] == 0.0
    assert parsed["cat_category"] == "CAT_II"
    assert parsed["vertical_vis"] == "VV002"
    assert "FZFG" in parsed["wx_tokens"]


def test_jet_vs_regional_verdict_divergence() -> None:
    metar = parse_metar("VIDP 140300Z 01003KT 0350 R28/0350N FG 05/05 Q1017")
    v_jet = evaluate_passenger_verdict(AIRPORTS["VIDP"], metar, [], [], "CAT3B_JET")
    v_reg = evaluate_passenger_verdict(AIRPORTS["VIDP"], metar, [], [], "CAT1_REGIONAL")
    assert v_jet["verdict"] == "HOLD_CAB_ADVISORY"
    assert v_reg["verdict"] == "HIGH_DIVERSION_RISK"


@pytest.mark.parametrize(
    ("raw_taf", "expected_min_vis", "expected_cat"),
    [
        (
            "TAF VICG 170500Z 1706/1812 VRB02KT 1500 HZ SKC BECMG 1718/1720 1000 BR TEMPO 1800/1804 0800 FG VV/// BECMG 1806/1808 32010KT 3000 HZ",
            800,
            "CAT_I",
        ),
        (
            "TAF VIDP 140000Z 1400/1424 00000KT 0100 FG VV/// BECMG 1405/1407 0800 BR BECMG 1408/1410 2500 HZ",
            100,
            "CAT_IIIB",
        ),
        (
            "TAF VIJP 170800Z 1709/1718 18004KT 4000 HZ NSC BECMG 1711/1713 04003KT 3000 HZ",
            3000,
            "NORMAL",
        ),
    ],
)
def test_parse_taf_change_groups(raw_taf: str, expected_min_vis: int, expected_cat: str) -> None:
    windows = parse_taf(raw_taf)
    worst = max(windows, key=lambda w: (w["cat_severity"], -w["vis_m"]))
    assert worst["vis_m"] == expected_min_vis
    assert worst["cat_category"] == expected_cat


def test_parse_taf_windows_and_verdict() -> None:
    snap = build_historical_replay_snapshot("VIDP")
    assert snap["is_replay"] is True
    assert snap["cat_category"] == "CAT_IIIB"
    assert snap["verdict_regional"]["verdict"] == "HIGH_DIVERSION_RISK"

    ssml = build_bilingual_ssml(snap)
    assert ssml.startswith("<speak>") and "drishyata 50 meter" in ssml

    plain = build_bilingual_plain_text(snap)
    assert "<speak>" not in plain and "<break" not in plain
    assert "drishyata 50 meter" in plain

    clear_m = parse_metar("VIDP 171000Z 30009KT 2500 HZ NSC 20/04 Q1016 NOSIG")
    verdict = evaluate_passenger_verdict(AIRPORTS["VIDP"], clear_m, [], [], "CAT3B_JET")
    assert verdict["verdict"] == "ON_TIME"


def test_store_transitions_fencing_and_watch_idempotency() -> None:
    store = LocalFogStore()
    snap = build_historical_replay_snapshot("VIDP")
    snap["cat_category"] = "NORMAL"
    snap["cat_severity"] = 0
    stored1, trans1, _ = store.record_snapshot(snap)
    assert stored1["state_epoch"] == 1
    assert trans1 is False

    snap2 = build_historical_replay_snapshot("VIDP")
    stored2, trans2, prev = store.record_snapshot(snap2)
    assert stored2["state_epoch"] == 2
    assert trans2 is True
    assert prev == "NORMAL"

    claimed = store.claim_transition_lock("VIDP", expected_epoch=2)
    assert claimed["state_epoch"] == 3
    with pytest.raises(TransitionConflictError):
        store.claim_transition_lock("VIDP", expected_epoch=2)

    w1 = store.create_watch("VIDP", "6E-204", "CAT3B_JET", "passenger@example.com", "idem-w1")
    assert w1["status"] == "ARMED"
    with pytest.raises(DuplicateWatchError) as exc_info:
        store.create_watch("VIDP", "6E-204", "CAT3B_JET", "passenger@example.com", "idem-w1")
    assert exc_info.value.existing_watch_id == w1["watch_id"]


def _make_snap(icao: str, rvr_m: int, cat: str) -> dict:
    meta = AIRPORTS[icao]
    metar = {
        "icao": icao,
        "effective_rvr_m": rvr_m,
        "cat_category": cat,
        "cat_severity": 0 if cat == "NORMAL" else 4,
    }
    return {
        "icao": icao,
        "iata": meta["iata"],
        "city": meta["city"],
        "min_rvr_m": meta["min_rvr_m"],
        "effective_rvr_m": rvr_m,
        "cat_category": cat,
        "taf_windows": [],
        "hourly_burnoff": [],
        "verdict_jet": evaluate_passenger_verdict(meta, metar, [], [], "CAT3B_JET"),
        "verdict_regional": evaluate_passenger_verdict(meta, metar, [], [], "CAT1_REGIONAL"),
    }


def test_evaluate_route_verdict_corridors() -> None:
    del_clear = _make_snap("VIDP", 2300, "NORMAL")
    sxr_clear = _make_snap("VISR", 2000, "NORMAL")
    sxr_fog = _make_snap("VISR", 300, "CAT_II")
    del_fog = _make_snap("VIDP", 40, "BELOW_MINIMUMS")
    atr_mid = _make_snap("VIAR", 350, "CAT_II")

    both_ok = evaluate_route_verdict(del_clear, sxr_clear, "CAT3B_JET")
    assert both_ok["verdict"] == "ON_TIME"
    assert both_ok["bottleneck"] == "NONE"

    dest_block = evaluate_route_verdict(del_clear, sxr_fog, "CAT3B_JET")
    assert dest_block["verdict"] == "HIGH_DIVERSION_RISK"
    assert dest_block["bottleneck"] == "DESTINATION"
    assert dest_block["bottleneck_icao"] == "VISR"
    assert "Srinagar" in dest_block["route_headline"]

    both_fog = evaluate_route_verdict(del_fog, sxr_fog, "CAT3B_JET")
    assert both_fog["verdict"] == "HIGH_DIVERSION_RISK"
    assert both_fog["bottleneck"] == "BOTH"

    jet_ok = evaluate_route_verdict(del_clear, atr_mid, "CAT3B_JET")
    reg_block = evaluate_route_verdict(del_clear, atr_mid, "CAT1_REGIONAL")
    assert jet_ok["verdict"] == "HOLD_CAB_ADVISORY"
    assert reg_block["verdict"] == "HIGH_DIVERSION_RISK"
    assert reg_block["bottleneck"] == "DESTINATION"


def test_evaluate_rail_connection_fog_mode() -> None:
    del_clear = _make_snap("VIDP", 2200, "NORMAL")
    lko_clear = _make_snap("VILK", 1800, "NORMAL")
    jp_clear = _make_snap("VIJP", 2000, "NORMAL")
    del_fog = _make_snap("VIDP", 50, "CAT_IIIB")
    lko_haze = _make_snap("VILK", 400, "CAT_II")

    # NDLS -> LKO uses junction LKO (12m platform walk)
    safe = evaluate_rail_connection(del_clear, lko_clear, scheduled_layover_min=45, data_age_min=15)
    assert safe["connection_status"] == "SAFE"
    assert safe["should_alert"] is False
    assert safe["speed_cap_kmh"] == 110
    assert safe["transfer_station_code"] == "LKO"
    assert safe["platform_transfer_min"] == 12
    assert "LKO walk" in safe["alert_decision_reason"]
    assert "max raftaar" in safe["briefing_text"]

    # JP -> NDLS uses junction NDLS (18m platform walk)
    jp_ndls = evaluate_rail_connection(jp_clear, del_fog, scheduled_layover_min=45, data_age_min=30)
    assert jp_ndls["connection_status"] == "LIKELY_MISSED"
    assert jp_ndls["should_alert"] is True
    assert jp_ndls["transfer_station_code"] == "NDLS"
    assert jp_ndls["platform_transfer_min"] == 18
    assert jp_ndls["estimated_delay_min"] == 110
    assert jp_ndls["patchy_update_buffer_min"] == 10

    tight = evaluate_rail_connection(del_clear, lko_haze, scheduled_layover_min=70, data_age_min=15)
    assert tight["connection_status"] == "AT_RISK"
    assert tight["should_alert"] is True
    assert tight["speed_cap_kmh"] == 75
    assert tight["alert_action"] == "WARN_EARLY"

    # Reported Leg-1 delay overrides clear fog delay
    reported_late = evaluate_rail_connection(
        del_clear, lko_clear, scheduled_layover_min=60, data_age_min=5, reported_delay_min=45
    )
    assert reported_late["fog_delay_min"] == 0
    assert reported_late["reported_delay_min"] == 45
    assert reported_late["estimated_delay_min"] == 45
    assert reported_late["delay_source"] == "reported"
    assert reported_late["effective_margin_min"] == -2
    assert reported_late["alert_action"] == "REBOOK_NOW"
    assert "reported delay" in reported_late["alert_decision_reason"]

    # Patchy freshness flips a borderline safe transfer into WARN_EARLY / REBOOK_NOW
    live_ok = evaluate_rail_connection(del_clear, lko_clear, scheduled_layover_min=35, data_age_min=5)
    patchy_warn = evaluate_rail_connection(del_clear, lko_clear, scheduled_layover_min=35, data_age_min=75)
    assert live_ok["alert_action"] == "HOLD_SILENT"
    assert patchy_warn["alert_action"] == "REBOOK_NOW"
    assert patchy_warn["patchy_update_buffer_min"] == 25


def test_evaluate_flight_connection_and_route_layover() -> None:
    del_clear = _make_snap("VIDP", 2200, "NORMAL")
    sxr_clear = _make_snap("VISR", 2000, "NORMAL")
    del_fog = _make_snap("VIDP", 50, "CAT_IIIB")
    sxr_haze = _make_snap("VISR", 400, "CAT_I")

    # Clear weather, generous layover -> HOLD_SILENT
    safe = evaluate_flight_connection(del_clear, sxr_clear, layover_min=90, data_age_min=5)
    assert safe["connection_status"] == "SAFE"
    assert safe["alert_action"] == "HOLD_SILENT"
    assert safe["terminal_transfer_min"] == 30
    assert safe["effective_margin_min"] == 55
    assert safe["delay_source"] == "none"

    # Reported Leg-1 delay on clear day -> WARN_EARLY / REBOOK_NOW
    late = evaluate_flight_connection(
        del_clear, sxr_clear, layover_min=90, reported_delay_min=60, data_age_min=75
    )
    assert late["delay_source"] == "reported"
    assert late["estimated_delay_min"] == 60
    assert late["patchy_update_buffer_min"] == 25
    assert late["effective_margin_min"] == -25
    assert late["alert_action"] == "REBOOK_NOW"
    assert "reported delay" in late["alert_decision_reason"]

    # Fog ground hold at origin triggers connection risk
    fog_conn = evaluate_flight_connection(del_fog, sxr_haze, layover_min=90, data_age_min=5)
    assert fog_conn["fog_delay_min"] == 90
    assert fog_conn["connection_status"] == "LIKELY_MISSED"
    assert fog_conn["alert_action"] == "REBOOK_NOW"

    # evaluate_route_verdict omits connection when layover_min is None and includes it when set
    plain = evaluate_route_verdict(del_clear, sxr_clear)
    assert "connection" not in plain
    with_layover = evaluate_route_verdict(del_clear, sxr_clear, layover_min=90, reported_delay_min=45, data_age_min=5)
    assert with_layover["connection"]["scheduled_layover_min"] == 90
    assert with_layover["connection"]["reported_delay_min"] == 45
    assert with_layover["connection"]["alert_action"] == "WARN_EARLY"
