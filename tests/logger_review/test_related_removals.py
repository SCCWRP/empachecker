import re

from fakes import FakeStore
from proj.logger_review_lib import store as store_mod
from test_api import SID, make, store, raw  # noqa: F401  (fixtures)

PAJ_OTHER, CAR = 1729879198, 1770672364
URL = f"/logger-review/api/submissions/{SID}/related-removals"


def saved(status="draft", removed=(), kept=(), reviewer="janw@sccwrp.org"):
    return {"status": status, "notes": "", "removeFails": False, "thresholds": None, "reviewedParameters": [],
            "removedPeriods": [{"start": a, "end": b} for a, b in removed],
            "keptPeriods": [{"start": a, "end": b} for a, b in kept], "reviewerEmail": reviewer}


def test_returns_overlapping_removals_of_other_submissions_at_the_same_estuary(store, raw):
    store.reviews[PAJ_OTHER] = saved("finalized", removed=[("2025-06-28T00:00:00", "2025-06-28T06:00:00")])
    r = make(store).get(URL)
    assert r.status_code == 200
    assert r.get_json() == {"items": [{"submissionId": PAJ_OTHER, "sensorType": "troll", "station": raw[PAJ_OTHER][0]["stationno"],
                                       "start": "2025-06-28T00:00:00", "end": "2025-06-28T06:00:00",
                                       "status": "finalized", "reviewer": "janw@sccwrp.org"}]}


def test_only_the_same_siteid(store):
    store.reviews[CAR] = saved(removed=[("2025-06-28T00:00:00", "2025-06-28T06:00:00")])
    assert make(store).get(URL).get_json() == {"items": []}


def test_only_overlapping_periods_edges_inclusive(store):
    # this submission reads 2025-06-27T06:00 to 2025-06-30T23:45
    store.reviews[PAJ_OTHER] = saved(removed=[
        ("2025-06-01T00:00:00", "2025-06-27T05:59:59"),      # ends before the first reading
        ("2025-06-27T00:00:00", "2025-06-27T06:00:00"),      # touches the first reading
        ("2025-06-30T23:45:00", "2025-07-02T00:00:00"),      # touches the last reading
        ("2025-06-30T23:45:01", "2025-07-02T00:00:00")])     # starts after the last reading
    got = make(store).get(URL).get_json()["items"]
    assert [i["start"] for i in got] == ["2025-06-27T00:00:00", "2025-06-30T23:45:00"]


def test_excludes_this_submission_and_good_periods_and_sorts_by_start(store, raw):
    third = 1770999999
    raw[third] = [dict(r, submissionid=third, sensortype="ysi") for r in raw[PAJ_OTHER]]
    store.reviews[SID] = saved(removed=[("2025-06-28T00:00:00", "2025-06-28T06:00:00")])
    store.reviews[PAJ_OTHER] = saved(removed=[("2025-06-29T00:00:00", "2025-06-29T01:00:00")],
                                     kept=[("2025-06-28T00:00:00", "2025-06-28T06:00:00")])
    store.reviews[third] = saved("finalized", removed=[("2025-06-28T12:00:00", "2025-06-28T13:00:00")])
    got = make(store).get(URL).get_json()["items"]
    assert [(i["submissionId"], i["start"], i["sensorType"]) for i in got] == [
        (third, "2025-06-28T12:00:00", "ysi"), (PAJ_OTHER, "2025-06-29T00:00:00", "troll")]


def test_not_open_submission_is_404_and_signed_out_is_401(store):
    assert make(store).get("/logger-review/api/submissions/12345/related-removals").status_code == 404
    assert make(store, who=None).get(URL).status_code == 401
    c = make(store)
    c.application.config["LOGGER_REVIEW_SUBMISSION_IDS"] = [CAR]
    assert c.get(URL).status_code == 404


def test_open_limit_does_not_filter_the_other_submissions(store):
    store.reviews[PAJ_OTHER] = saved(removed=[("2025-06-28T00:00:00", "2025-06-28T06:00:00")])
    c = make(store)
    c.application.config["LOGGER_REVIEW_SUBMISSION_IDS"] = [SID]
    assert len(c.get(URL).get_json()["items"]) == 1


def test_sql_is_read_only_and_parameterised():
    sql = store_mod.SQL_RELATED_REMOVALS
    assert re.match(r"\s*WITH", sql) and not re.search(r"\b(INSERT|UPDATE|DELETE|DROP|ALTER|CREATE|TRUNCATE|GRANT)\b", sql)
    assert ":sid" in sql and not re.search(r"'(?!remove')[^']*'", sql)
    assert "period_type = 'remove'" in sql and "submissionid <> :sid" in sql
    assert re.findall(r"\bsde\.[a-z_]+", sql) and set(re.findall(r"\bsde\.[a-z_]+", sql)) == {
        "sde.tbl_wq_logger_raw", "sde.tbl_wq_logger_review", "sde.tbl_wq_logger_review_period"}
