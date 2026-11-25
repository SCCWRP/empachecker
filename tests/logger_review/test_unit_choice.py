"""Unit question on the review page: the choice is only recorded (payload, validation, finalization ignores it)."""
import copy
import json
import time

import pytest

from fakes import FakeUnitStore, tracking_row
from proj.logger_review_lib import removal, series as sr, validation
from proj.logger_review_lib.validation import ValidationError
from test_api import A, SID, decide, draft, make_app

OPTIONS = {"depth": ["m", "ft", "cm"], "pressure": ["cmH2O", "dbar", "mbar", "psi", "bar", "mmHg", "kPa"]}
DEPTH_SID = 1729879198


def payload_series(rows_by_sid, fixture, sid, parameter, options=OPTIONS):
    data = sr.build_submission(sid, rows_by_sid[sid], fixture["sites"], sr.load_defaults(), unit_options=options)
    key = next(k for k, s in data["series"].items() if s["parameter"] == parameter)
    return key, data["series"][key]


# ---- payload

def test_payload_offers_unit_choices_but_no_conversion(rows_by_sid, fixture):
    _, s = payload_series(rows_by_sid, fixture, DEPTH_SID, "depth")
    assert s["unit"] == "m" and s["unit_choices"] == ["m", "ft", "cm"]
    assert "defaults_by_unit" not in s
    json.dumps(s, allow_nan=False)


def test_recorded_unit_is_offered_even_when_not_in_the_lookup(rows_by_sid, fixture):
    _, s = payload_series(rows_by_sid, fixture, SID, "pressure", options={"pressure": ["dbar", "kPa"]})
    assert s["unit_choices"] == ["cmH2O", "dbar", "kPa"]
    _, s = payload_series(rows_by_sid, fixture, SID, "pressure", options=None)
    assert s["unit_choices"] == ["cmH2O"]


# ---- validation

@pytest.mark.parametrize("unit,expected", [("kPa", "kPa"), ("  kPa ", "kPa"), ("", None), (None, None), ("x" * 50, "x" * 50)])
def test_validation_accepts_a_unit(unit, expected):
    out = validation.thresholds({"k": {"unit": unit, "range": {"fail_max": 5}}})
    assert out["k"].get("unit") == expected and out["k"]["range"] == {"fail_max": 5}


@pytest.mark.parametrize("unit", [5, ["m"], True, "x" * 51])
def test_validation_rejects_a_bad_unit(unit):
    with pytest.raises(ValidationError, match="unit"):
        validation.thresholds({"k": {"unit": unit}})


def test_unit_only_block_is_valid():
    assert validation.thresholds({"k": {"unit": "cm"}}) == {"k": {"unit": "cm"}}


# ---- finalization

def test_saved_unit_does_not_change_removed_readings(rows_by_sid, fixture):
    rows = rows_by_sid[SID]
    cfg = sr.load_defaults()
    key, _ = payload_series(rows_by_sid, fixture, SID, "pressure")
    recorded = removal.removed_readings(rows, None, True, [], [], cfg)
    assert len({oid for oid, p in recorded if p == "pressure"}) == 44
    for unit in ("mbar", "kPa", "bar", "cmH2O"):
        assert removal.removed_readings(rows, {key: {"unit": unit}}, True, [], [], cfg) == recorded


def test_saved_tests_are_used_as_reviewed_whatever_the_unit(rows_by_sid, fixture):
    rows = rows_by_sid[SID]
    cfg = sr.load_defaults()
    key, s = payload_series(rows_by_sid, fixture, SID, "pressure")
    block = copy.deepcopy(s["defaults"])
    block["range"]["fail_min"] = 1200.0
    plain = removal.removed_readings(rows, {key: block}, True, [], [], cfg)
    assert len({oid for oid, p in plain if p == "pressure"}) > 44
    assert removal.removed_readings(rows, {key: {"unit": "mbar", **block}}, True, [], [], cfg) == plain
    others = {x for x in removal.removed_readings(rows, None, True, [], [], cfg) if x[1] != "pressure"}
    assert {x for x in plain if x[1] != "pressure"} == others


def test_resolved_thresholds_ignore_the_unit(rows_by_sid, fixture):
    rows = rows_by_sid[SID]
    key, s = payload_series(rows_by_sid, fixture, SID, "pressure")
    out = removal.resolved_thresholds(rows, {key: {"unit": "mbar"}})
    base = removal.resolved_thresholds(rows, None)
    assert {k: {t: v for t, v in b.items() if t != "unit"} for k, b in out.items()} == base
    assert out[key]["range"] == s["defaults"]["range"] and out[key]["unit"] == "mbar"   # recorded, not applied


def test_effective_thresholds_ignore_the_unit(rows_by_sid, fixture):
    cfg = sr.load_defaults()
    s = next(x for x in sr.build_series(sr.normalize_rows(rows_by_sid[SID]), cfg, fixture["sites"]) if x.parameter == "pressure")
    assert sr.effective_thresholds(s, {"unit": "bar"}, cfg) == s.defaults
    assert sr.effective_thresholds(s, None, cfg) == s.defaults
    edited = {"range": {"fail_max": 1}}
    assert sr.effective_thresholds(s, {"unit": "kPa", **edited}, cfg) == edited


# ---- API: save, restore, finalize, unit review row

@pytest.fixture()
def unit_store(rows_by_sid, fixture):
    raw = {sid: [dict(r, projectid="P1", raw_h2otemp_qcflag_human=1) for r in rows] for sid, rows in rows_by_sid.items()}
    return FakeUnitStore([tracking_row(SID, 100, "logger_formatted")], raw, fixture["sites"])


def signed_in(store):
    c = make_app(store).test_client()
    with c.session_transaction() as s:
        s["logger_review_email"] = A
        s["logger_review_signed_at"] = time.time()
    return c


def pressure_key(c):
    data = c.get(f"/logger-review/api/submissions/{SID}").get_json()["submission"]
    return data, next(k for k, s in data["series"].items() if s["parameter"] == "pressure")


def test_payload_offers_units_from_the_lookup_and_saved_unit_comes_back(unit_store):
    c = signed_in(unit_store)
    data, key = pressure_key(c)
    assert data["series"][key]["unit_choices"] == OPTIONS["pressure"]
    r = c.put(f"/logger-review/api/submissions/{SID}/review", json=draft(thresholds={key: {"unit": "mbar"}}))
    assert r.status_code == 200 and r.get_json()["review"]["thresholds"] == {key: {"unit": "mbar"}}
    assert c.get(f"/logger-review/api/submissions/{SID}").get_json()["review"]["thresholds"][key]["unit"] == "mbar"


def test_finalize_ignores_the_saved_unit(unit_store):
    c = signed_in(unit_store)
    data, key = pressure_key(c)
    nulls = lambda: sum(r["raw_pressure"] is None for r in unit_store.final[SID])
    body = draft(removeFails=True, reviewedParameters=list(data["series"]), thresholds={key: {"unit": "mbar"}})
    assert c.put(f"/logger-review/api/submissions/{SID}/review", json=body).status_code == 200
    assert decide(c, "finalized").status_code == 200
    assert nulls() == 44
    assert unit_store.reviews[SID]["thresholds"][key]["unit"] == "mbar"
    body["thresholds"] = None
    c.put(f"/logger-review/api/submissions/{SID}/review", json=body)
    assert decide(c, "finalized").status_code == 200
    assert nulls() == 44


def seed_unit_row(store, key):
    site, station, sensortype, sensorid, parameter, unit = key.split("|")
    store.units[1] = {"objectid": 1, "series_key": key, "submissionid": SID, "siteid": site, "stationno": float(station),
                      "sensortype": sensortype, "sensorid": sensorid, "parameter": parameter, "recorded_unit": unit,
                      "flagged": True, "correct_unit": None, "reviewer_email": None, "reviewed_date": None}


def test_chosen_unit_is_not_written_to_the_unit_review_table(unit_store):
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    seed_unit_row(unit_store, key)
    put = lambda unit: c.put(f"/logger-review/api/submissions/{SID}/review", json=draft(thresholds={key: {"unit": unit}}))
    for unit in ("mbar", "psi", "cmH2O", "furlongs"):
        assert put(unit).status_code == 200
    assert unit_store.units[1]["correct_unit"] is None and unit_store.units[1]["reviewer_email"] is None
    assert {w[0] for w in unit_store.writes} == {"draft"}                 # only drafts were written
    assert unit_store.reviews[SID]["thresholds"][key] == {"unit": "furlongs"}


def test_validation_accepts_unit_request_sent():
    assert validation.thresholds({"k": {"unit": "cm", "unit_request_sent": " cm "}}) == {"k": {"unit": "cm", "unit_request_sent": "cm"}}
    assert validation.thresholds({"k": {"unit_request_sent": None}}) == {"k": {}}
    for bad in (5, ["cm"], "x" * 51):
        with pytest.raises(ValidationError, match="unit_request_sent"):
            validation.thresholds({"k": {"unit_request_sent": bad}})
