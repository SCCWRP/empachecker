"""POST /logger-review/api/submissions/<sid>/unit-change: the email with the UPDATE script. Mail is always stubbed."""
import pytest

from proj import logger_review as lr
from test_api import A, SID, draft
from test_unit_choice import pressure_key, signed_in, unit_store  # noqa: F401  (fixture)

URL = f"/logger-review/api/submissions/{SID}/unit-change"


@pytest.fixture()
def sent(monkeypatch):
    box = []
    monkeypatch.setattr(lr, "send_unit_change_email", lambda to, subject, body: box.append((to, subject, body)))
    return box


def post(c, key, unit):
    return c.post(URL, json={"seriesKey": key, "unit": unit})


def test_sends_once_with_the_sql_and_row_count(unit_store, sent):
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    n = sum(1 for r in unit_store.raw[SID] if r.get("raw_pressure_unit") == "cmH2O")
    r = post(c, key, "dbar")
    assert r.status_code == 200 and r.get_json() == {"sent": True, "rows": n} and n > 0
    to, subject, body = sent[0]
    site, station, stype, sensor = key.split("|")[:4]
    assert to == "duyn@sccwrp.org" and len(sent) == 1
    assert subject == f"Logger review unit change: submission {SID} raw_pressure cmH2O to dbar"
    assert f"set raw_pressure_unit = 'dbar'" in body and f"-- Expected: UPDATE {n}" in body
    assert f"where submissionid = {SID} and siteid = '{site}' and stationno = {int(float(station))} and sensortype = '{stype}'" in body
    assert f"and sensorid = '{sensor}' and raw_pressure_unit = 'cmH2O';" in body
    assert body.index("begin;") < body.index("update sde.tbl_wq_logger_raw") < body.index("commit;") < body.index("-- Verify")
    assert f"-- Requested by {A} on " in body and "recorded unit 'cmH2O' -> 'dbar'" in body
    assert f"expect {n} rows with the new unit" in body and "http://localhost/logger-review" in body
    assert unit_store.units == {} and {w[0] for w in unit_store.writes} == {"draft"}   # no unit review write



def test_second_call_with_the_same_unit_does_not_send_but_another_unit_does(unit_store, sent):
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    assert post(c, key, "dbar").get_json()["sent"] is True
    assert unit_store.reviews[SID]["thresholds"][key]["unit_request_sent"] == "dbar"
    assert post(c, key, "dbar").get_json() == {"sent": False, "already": True}
    assert len(sent) == 1
    assert post(c, key, "psi").get_json()["sent"] is True and len(sent) == 2
    assert unit_store.reviews[SID]["thresholds"][key]["unit_request_sent"] == "psi"


def test_the_saved_draft_keeps_other_fields(unit_store, sent):
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    c.put(f"/logger-review/api/submissions/{SID}/review", json=draft(notes="keep me", thresholds={key: {"unit": "dbar"}}))
    post(c, key, "dbar")
    rv = unit_store.reviews[SID]
    assert rv["notes"] == "keep me" and rv["thresholds"][key] == {"unit": "dbar", "unit_request_sent": "dbar"}


@pytest.mark.parametrize("key,unit", [("nope|1|a|b|pressure|cmH2O", "dbar"), (None, "dbar"), ("k", None), ("k", ""),
                                      ("PRESSURE", "dbar"), ("{key}", "cmH2O"), ("{key}", "furlongs"), ("{key}", "x" * 51)])
def test_invalid_requests_are_400(unit_store, sent, key, unit):
    c = signed_in(unit_store)
    real = pressure_key(c)[1]
    key = real if key == "{key}" else key
    r = post(c, key, unit)
    assert r.status_code == 400 and r.get_json()["error"]["code"] == "invalid_input" and sent == []


def test_not_signed_in_and_not_open_submission(unit_store, sent):
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    assert c.post(f"/logger-review/api/submissions/999/unit-change", json={"seriesKey": key, "unit": "dbar"}).status_code == 404
    c.post("/logger-review/api/logout")
    assert post(c, key, "dbar").status_code == 401 and sent == []
    c2 = signed_in(unit_store)
    c2.application.config["LOGGER_REVIEW_SUBMISSION_IDS"] = [1]
    assert post(c2, key, "dbar").status_code == 404 and sent == []


def test_mail_failure_is_502_and_not_recorded(unit_store, monkeypatch):
    def boom(*a):
        raise OSError("smtp down")
    monkeypatch.setattr(lr, "send_unit_change_email", boom)
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    r = post(c, key, "dbar")
    assert r.status_code == 502 and r.get_json()["error"]["code"] == "email_failed" and "emailed" in r.get_json()["error"]["message"]
    assert SID not in unit_store.reviews                   # not marked as sent, so a retry sends


def test_recipient_can_be_configured(unit_store, sent):
    c = signed_in(unit_store)
    c.application.config["LOGGER_REVIEW_UNIT_EMAIL"] = "someone@example.org"
    _, key = pressure_key(c)
    post(c, key, "dbar")
    assert sent[0][0] == "someone@example.org"


def test_null_recorded_unit_uses_is_null(unit_store, sent):
    for r in unit_store.raw[SID]:
        r["raw_pressure_unit"] = None
    c = signed_in(unit_store)
    data = c.get(f"/logger-review/api/submissions/{SID}").get_json()["submission"]
    key = next(k for k, s in data["series"].items() if s["parameter"] == "pressure")
    assert key.endswith("|Not recorded")
    assert post(c, key, "dbar").status_code == 200
    _, subject, body = sent[0]
    assert "raw_pressure_unit is null;" in body and "raw_pressure_unit = 'Not recorded'" not in body
    assert subject.endswith("raw_pressure Not recorded to dbar") and "recorded unit 'Not recorded' -> 'dbar'" in body


def test_unit_with_a_quote_is_escaped(unit_store, sent, monkeypatch):
    monkeypatch.setattr(unit_store, "unit_options", lambda: {"pressure": ["cmH2O", "d'bar"]})
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    assert post(c, key, "d'bar").status_code == 200
    assert "set raw_pressure_unit = 'd''bar'" in sent[0][2]


def test_control_characters_are_rejected(unit_store, sent, monkeypatch):
    monkeypatch.setattr(unit_store, "unit_options", lambda: {"pressure": ["cmH2O", "d\nbar"]})
    c = signed_in(unit_store)
    _, key = pressure_key(c)
    assert post(c, key, "d\nbar").status_code == 400 and sent == []
