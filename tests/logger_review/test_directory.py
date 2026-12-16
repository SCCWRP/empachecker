"""GET /logger-review/api/my-submissions: the directory table's data, per signed-in reviewer."""
import pytest

from proj import logger_review as lr
from proj.logger_review_lib import series as sr
from proj.logger_review_lib import store as st
from test_api import A, B, SID, decide, draft, make, make_app, ready, series_keys, store, raw  # noqa: F401  (fixtures)
from test_review_limit import limited  # noqa: F401

URL = "/logger-review/api/my-submissions"
OTHER = 1770672364


@pytest.fixture(autouse=True)
def fresh_cache():
    lr._dir_cache.clear()
    yield
    lr._dir_cache.clear()


def items(c, **kw):
    return {i["submissionId"]: i for i in c.get(URL).get_json()["items"]}


def test_requires_sign_in(store):
    assert make(store, who=None).get(URL).status_code == 401


def test_rows_carry_what_the_table_needs(store):
    j = make(store).get(URL).get_json()
    assert j["total"] == 3 and [i["submissionId"] for i in j["items"]] == [str(SID), str(OTHER), "1729879198"]
    one = items(make(store))[str(SID)]
    assert one["estuaryName"] == "Pajaro River" and one["siteId"] == "CC-PAJ" and one["sensorType"] == "CTD"
    assert one["years"] == [2025] and one["station"] is not None
    assert one["status"] == "not_started" and one["statusLabel"] == "Not started" and one["lastEdited"] is None
    assert one["parameterCount"] == len(one["parameters"]) > 0 and one["finalizedCount"] == 0
    assert all(p["key"] and p["label"] == sr.TITLES[p["key"]] and "raw_" not in p["label"] and p["finalized"] is False for p in one["parameters"])


def test_parameters_are_the_raw_columns_with_a_real_reading(store, raw):
    for r in raw[SID]:
        r["raw_orp"] = -88
        r["raw_ph"] = None
    first = items(make(store))[str(SID)]
    names = [p["key"] for p in first["parameters"]]
    assert "orp" not in names and "ph" not in names and "h2otemp" in names


def test_status_and_progress_follow_the_reviewers_own_rows(store):
    a = make(store, who=A)
    keys = series_keys(a)
    a.put(f"/logger-review/api/submissions/{SID}/review", json=draft(reviewedParameters=keys[:1]))
    row = items(a)[str(SID)]
    assert row["status"] == "in_progress" and row["statusLabel"] == "In progress" and row["lastEdited"]
    assert row["finalizedCount"] == 1
    assert [p["key"] for p in row["parameters"] if p["finalized"]] == [lr.series_parameter(keys[0])]
    ready(a)
    decide(a, "finalized")
    row = items(a)[str(SID)]
    assert row["status"] == "finalized" and row["finalizedCount"] == row["parameterCount"]


def test_reviewers_never_see_each_others_status(store):
    a, b = make(store, who=A), make(store, who=B)
    ready(a)
    decide(a, "finalized")
    b.put(f"/logger-review/api/submissions/{OTHER}/review", json=draft())
    assert items(a)[str(SID)]["status"] == "finalized" and items(a)[str(OTHER)]["status"] == "not_started"
    assert items(b)[str(SID)]["status"] == "not_started" and items(b)[str(OTHER)]["status"] == "in_progress"
    assert items(b)[str(SID)]["finalizedCount"] == 0 and items(b)[str(SID)]["lastEdited"] is None


def test_rejected_and_other_decisions_map_to_four_statuses(store):
    a = make(store, who=A)
    assert a.post(f"/logger-review/api/submissions/{SID}/decision", json={"decision": "rejected", "note": "bad"}).status_code == 200
    assert items(a)[str(SID)]["status"] == "rejected" and items(a)[str(SID)]["statusLabel"] == "Rejected"
    store.reviews[(OTHER, A)] = {**store.reviews[(SID, A)], "status": "needs_another_qa"}
    row = items(a)[str(OTHER)]
    assert row["status"] == "in_progress" and row["decision"] == "needs_another_qa"
    assert set(lr.DIRECTORY_STATUS.values()) == {"not_started", "in_progress", "finalized", "rejected"}


def test_only_open_submissions_are_listed(store):
    c = limited(store, [SID])
    assert [i["submissionId"] for i in c.get(URL).get_json()["items"]] == [str(SID)]


def test_raw_aggregate_is_cached_between_requests(store):
    c = make(store)
    c.get(URL)
    c.get(URL)
    assert store.directory_calls == 1


def test_missing_review_tables_are_a_503(store):
    store.missing_tables = True
    assert make(store).get(URL).status_code == 503


def test_sql_is_owner_scoped_and_reads_no_raw_rows_per_submission():
    assert "owner_email = :owner" in st.SQL_DIRECTORY_REVIEWS and "owner" not in st.DIRECTORY_REVIEWS[(True, False, True)]
    assert "reviewed_parameters" not in st.DIRECTORY_REVIEWS[(False, True, True)]
