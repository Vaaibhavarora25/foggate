"""Unit tests for ICAO METAR/TAF lexer, verdicts, replay builder, and fenced store."""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from foggate.feeds import build_historical_replay_snapshot
from foggate.icao_parser import (
    AIRPORTS,
    build_bilingual_ssml,
    evaluate_passenger_verdict,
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


def test_parse_taf_windows_and_verdict() -> None:
    raw_taf = (
        "TAF VICG 170500Z 1706/1812 VRB02KT 1500 HZ SKC "
        "BECMG 1718/1720 1000 BR TEMPO 1800/1804 0800 FG VV/// "
        "BECMG 1806/1808 32010KT 3000 HZ"
    )
    windows = parse_taf(raw_taf)
    assert len(windows) == 4
    assert any(w["cat_category"] == "CAT_I" and w["vis_m"] == 800 for w in windows)

    snap = build_historical_replay_snapshot("VIDP")
    assert snap["is_replay"] is True
    assert snap["cat_category"] == "CAT_IIIB"
    assert snap["verdict_regional"]["verdict"] == "HIGH_DIVERSION_RISK"
    ssml = build_bilingual_ssml(snap)
    assert ssml.startswith("<speak>") and "drishyata 50 meter" in ssml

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

    # Fenced transition claim: epoch 2 wins once, duplicate epoch 2 fails
    claimed = store.claim_transition_lock("VIDP", expected_epoch=2)
    assert claimed["state_epoch"] == 3
    with pytest.raises(TransitionConflictError):
        store.claim_transition_lock("VIDP", expected_epoch=2)

    w1 = store.create_watch("VIDP", "6E-204", "CAT3B_JET", "passenger@example.com", "idem-w1")
    assert w1["status"] == "ARMED"
    with pytest.raises(DuplicateWatchError) as exc_info:
        store.create_watch("VIDP", "6E-204", "CAT3B_JET", "passenger@example.com", "idem-w1")
    assert exc_info.value.existing_watch_id == w1["watch_id"]
