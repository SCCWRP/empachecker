"""Unit selector on the review page: payload, validation, finalization and the unit review row."""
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

def test_defaults_by_unit_depth_m_vs_cm(rows_by_sid, fixture):
    _, s = payload_series(rows_by_sid, fixture, DEPTH_SID, "depth")
    assert s["unit"] == "m" and s["unit_choices"] == ["m", "ft", "cm"]
    assert list(s["defaults_by_unit"]) == s["unit_choices"]
    assert s["defaults_by_unit"]["m"] == s["defaults"]            # the recorded unit is the unchanged defaults
    cm = s["defaults_by_unit"]["cm"]
    assert cm["range"]["fail_max"] == pytest.approx(600.0) and cm["range"]["suspect_min"] == pytest.approx(10.0)
    assert cm["spike"]["fail"] == pytest.approx(20.0) and cm["roc"]["min_step"] == pytest.approx(5.0)
    assert cm["roc"]["fail_sd"] == 3 and cm["flatline"]["fail_n"] == 5    # unit-free numbers stay
    assert s["defaults_by_unit"]["ft"] is None                    # no conversion known: null


def test_defaults_by_unit_pressure_cmh2o_vs_kpa(rows_by_sid, fixture):
    _, s = payload_series(rows_by_sid, fixture, SID, "pressure")
    assert s["unit"] == "cmH2O" and s["unit_choices"][:3] == ["cmH2O", "dbar", "mbar"]
    kpa = s["defaults_by_unit"]["kPa"]
    assert kpa["range"]["fail_min"] == pytest.approx(1040 / 10.1972) and kpa["spike"]["suspect"] == pytest.approx(10 / 10.1972)
    assert s["defaults_by_unit"]["bar"] is None and s["defaults_by_unit"]["mmHg"] is None
    assert s["defaults_by_unit"]["cmH2O"] == s["defaults"]
    json.dumps(s, allow_nan=False)


def test_numbers_come_from_thresholds_for_raw(rows_by_sid, fixture):
    cfg = sr.load_defaults()
    _, s = payload_series(rows_by_sid, fixture, SID, "pressure")
    for unit, got in s["defaults_by_unit"].items():
        want, known = sr.thresholds_for_raw("pressure", unit, cfg, fixture["sites"]["CC-PAJ"].get("region"))
        assert got == (want if known else None)


def test_recorded_unit_is_offered_even_when_not_in_the_lookup(rows_by_sid, fixture):
    _, s = payload_series(rows_by_sid, fixture, SID, "pressure", options={"pressure": ["dbar", "kPa"]})
    assert s["unit_choices"] == ["cmH2O", "dbar", "kPa"]
    _, s = payload_series(rows_by_sid, fixture, SID, "pressure", options=None)
    assert s["unit_choices"] == ["cmH2O"] and list(s["defaults_by_unit"]) == ["cmH2O"]


def test_unknown_recorded_unit_has_null_defaults():
    rows = [{"objectid": i, "siteid": "S", "stationno": 1, "sensortype": "t", "sensorid": "a",
             "samplecollectiontimestamp": f"2025-01-01T00:{i:02d}:00", "samplecollectiontimezone": "UTC",
             "raw_depth": 1.0 + i, "raw_depth_unit": "furlongs"} for i in range(5)]
    data = sr.build_submission(1, rows, {}, sr.load_defaults(), unit_options={"depth": ["m", "cm"]})
    s = next(iter(data["series"].values()))
    assert s["known_units"] is False and s["defaults_by_unit"]["furlongs"] is None
    assert s["defaults_by_unit"]["cm"]["range"]["fail_max"] == pytest.approx(600)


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

def test_saved_unit_changes_removed_readings(rows_by_sid, fixture):
    rows = rows_by_sid[SID]
    cfg = sr.load_defaults()
    key, _ = payload_series(rows_by_sid, fixture, SID, "pressure")
    pressure = lambda gone: {oid for oid, p in gone if p == "pressure"}
    recorded = removal.removed_readings(rows, None, True, [], [], cfg)
    as_mbar = removal.removed_readings(rows, {key: {"unit": "mbar"}}, True, [], [], cfg)
    as_kpa = removal.removed_readings(rows, {key: {"unit": "kPa"}}, True, [], [], cfg)
    assert len(pressure(recorded)) == 44 and len(pressure(as_mbar)) == 1       # fails turn into passes
    assert pressure(as_mbar) < pressure(recorded)
    assert len(pressure(as_kpa)) == 360                                         # and the other way
    nulls = lambda removed: sum(r["raw_pressure"] is None for r in removal.build_final_rows(rows, removed))
    assert (nulls(recorded), nulls(as_mbar), nulls(as_kpa)) == (44, 1, 360)


def test_saved_tests_win_over_the_unit_and_other_series_stay_default(rows_by_sid, fixture):
    rows = rows_by_sid[SID]
    cfg = sr.load_defaults()
    key, s = payload_series(rows_by_sid, fixture, SID, "pressure")
    block = {"unit": "mbar", **copy.deepcopy(s["defaults_by_unit"]["mbar"])}
    block["range"]["fail_min"] = 1200.0
    got = removal.removed_readings(rows, {key: block}, True, [], [], cfg)
    assert len({oid for oid, p in got if p == "pressure"}) > 44
    others = {x for x in removal.removed_readings(rows, None, True, [], [], cfg) if x[1] != "pressure"}
    assert {x for x in got if x[1] != "pressure"} == others


def test_resolved_thresholds_carry_the_unit(rows_by_sid, fixture):
    rows = rows_by_sid[SID]
    key, s = payload_series(rows_by_sid, fixture, SID, "pressure")
    out = removal.resolved_thresholds(rows, {key: {"unit": "mbar"}})
    assert out[key]["unit"] == "mbar" and out[key]["range"] == s["defaults_by_unit"]["mbar"]["range"]
    other = next(k for k in out if k != key)
    assert "unit" not in out[other]
    assert "unit" not in removal.resolved_thresholds(rows, {key: {"unit": s["unit"]}})[key]


def test_unknown_saved_unit_clears_thresholds(rows_by_sid, fixture):
    key, _ = payload_series(rows_by_sid, fixture, SID, "pressure")
    gone = removal.removed_readings(rows_by_sid[SID], {key: {"unit": "bar"}}, True, [], [])
    assert not {oid for oid, p in gone if p == "pressure"}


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


def test_finalize_uses_the_saved_unit(unit_store):
    c = signed_in(unit_store)
    data, key = pressure_key(c)
    nulls = lambda: sum(r["raw_pressure"] is None for r in unit_store.final[SID])
    body = draft(removeFails=True, reviewedParameters=list(data["series"]), thresholds={key: {"unit": "mbar"}})
    assert c.put(f"/logger-review/api/submissions/{SID}/review", json=body).status_code == 200
    assert decide(c, "finalized").status_code == 200
    assert nulls() == 1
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
