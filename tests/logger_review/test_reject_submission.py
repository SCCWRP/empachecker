"""Reject whole submission: decision rejected with a required reason, no final rows, undone by any later edit."""
import pytest

from proj.logger_review_lib import validation
from proj.logger_review_lib.validation import ValidationError
from test_api import A, B, SID, draft, make, ready, store, raw  # noqa: F401  (fixtures)

URL = f"/logger-review/api/submissions/{SID}"


def decide(c, decision="rejected", **extra):
    return c.post(URL + "/decision", json={"decision": decision, **extra})


def test_decision_body_returns_the_reason():
    assert validation.decision_body({"decision": "rejected", "note": "  dry sensor "}) == ("rejected", "dry sensor")
    assert validation.decision_body({"decision": "rejected", "note": "  "}) == ("rejected", None)
    assert validation.decision_body({"decision": "finalized"}) == ("finalized", None)
    for bad in (5, ["x"], "x" * 20001):
        with pytest.raises(ValidationError):
            validation.decision_body({"decision": "rejected", "note": bad})


def test_the_reason_is_required_and_added_to_the_notes(store):
    c = make(store)
    c.put(URL + "/review", json=draft(notes=""))
    r = decide(c)
    assert r.status_code == 400 and r.get_json()["error"]["code"] == "note_required" and store.reviews[SID]["status"] == "draft"
    r = decide(c, note="   ")
    assert r.status_code == 400
    r = decide(c, note="sensor was out of the water")
    review = r.get_json()["review"]
    assert r.status_code == 200 and review["status"] == "rejected" and review["notes"] == "Rejected: sensor was out of the water"
    assert review["reviewerEmail"] == A and review["decidedAt"] and review["finalizedDate"] is None


def test_the_reason_follows_existing_notes(store):
    c = make(store)
    c.put(URL + "/review", json=draft(notes="checked depth first"))
    assert decide(c, note="bad site").get_json()["review"]["notes"] == "checked depth first\n\nRejected: bad site"


def test_a_rejection_writes_no_final_rows_and_removes_old_ones(store):
    c = make(store)
    ready(c)
    assert c.post(URL + "/decision", json={"decision": "finalized"}).status_code == 200
    assert len(store.final[SID]) == 360
    assert decide(c, note="wrong data").status_code == 200
    assert SID not in store.final and store.writes[-1] == ("decision", SID, "rejected")


def test_a_rejection_needs_no_finalized_parameters_and_keeps_periods_and_thresholds(store):
    c = make(store)
    periods = [{"start": "2025-06-28T00:00:00", "end": "2025-06-28T06:00:00", "parameters": ["h2otemp"], "note": "x"}]
    c.put(URL + "/review", json=draft(notes="", removedPeriods=periods, removeFails=True, removeFailsParameters=["pressure"]))
    assert decide(c, note="no good").status_code == 200
    saved = store.reviews[SID]
    assert saved["removedPeriods"] == periods and saved["removeFails"] is True and saved["removeFailsParameters"] == ["pressure"]


def test_undo_is_any_save_and_returns_to_draft_without_final_rows(store):
    c = make(store)
    decide(c, note="oops")
    r = c.put(URL + "/review", json=draft(notes="Rejected: oops"))
    assert r.get_json()["review"]["status"] == "draft" and r.get_json()["review"]["reviewerEmail"] is None
    assert SID not in store.final
    ready(c)
    assert c.post(URL + "/decision", json={"decision": "finalized"}).status_code == 200


def test_a_rejection_is_the_signed_in_reviewers_own(store):
    a, b = make(store, who=A), make(store, who=B)
    ready(b)
    b.post(URL + "/decision", json={"decision": "finalized"})
    decide(a, note="not for me")
    assert a.get(URL).get_json()["review"]["status"] == "rejected"
    assert b.get(URL).get_json()["review"]["status"] == "finalized" and len(store.final[(SID, B)]) == 360
    items = lambda c: {i["submissionId"]: i["status"] for i in c.get("/logger-review/api/submissions").get_json()["items"]}
    assert items(a)[str(SID)] == "rejected" and items(b)[str(SID)] == "finalized"

