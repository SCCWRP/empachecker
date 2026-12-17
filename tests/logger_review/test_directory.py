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


def rows(c):
    return c.get(URL).get_json()["items"]


def items(c, **kw):
    """The first parameter row of every submission, by submission id."""
    out = {}
    for i in rows(c):
        out.setdefault(i["submissionId"], i)
    return out


def by_param(c, sid):
    return {i["parameter"]: i for i in rows(c) if i["submissionId"] == str(sid)}


def test_requires_sign_in(store):
    assert make(store, who=None).get(URL).status_code == 401


def test_one_row_per_submission_and_parameter(store):
    j = make(store).get(URL).get_json()
    assert j["total"] == len(j["items"])
    one = by_param(make(store), SID)
    assert len(one) > 1 and len(j["items"]) == sum(len(by_param(make(store), s)) for s in (SID, OTHER, 1729879198))
    row = next(iter(one.values()))
    assert row["estuaryName"] == "Pajaro River" and row["siteId"] == "CC-PAJ" and row["sensorType"] == "CTD"
    assert row["years"] == [2025] and row["station"] is not None
    assert row["status"] == "not_started" and row["statusLabel"] == "Not started" and row["lastEdited"] is None
    assert "parameters" not in row and "finalizedCount" not in row and "parameterCount" not in row
    for k, r in one.items():
        assert r["parameter"] == k and r["parameterLabel"] == sr.TITLES[k] and "raw_" not in r["parameterLabel"]
    assert [r["parameterOrder"] for r in one.values()] == list(range(len(one)))
    assert [r["submissionId"] for r in j["items"]][0] == str(SID)


def test_parameters_are_the_raw_columns_with_a_real_reading(store, raw):
    for r in raw[SID]:
        r["raw_orp"] = -88
        r["raw_ph"] = None
    names = list(by_param(make(store), SID))
    assert "orp" not in names and "ph" not in names and "h2otemp" in names


def test_row_status_follows_the_reviewers_own_parameters(store):
    a = make(store, who=A)
    keys = series_keys(a)
    first = lr.series_parameter(keys[0])
    a.put(f"/logger-review/api/submissions/{SID}/review", json=draft(reviewedParameters=keys[:1]))
    got = by_param(a, SID)
    assert got[first]["status"] == "finalized" and got[first]["statusLabel"] == "Finalized"
    others = [r for k, r in got.items() if k != first]
    assert others and all(r["status"] == "in_progress" and r["statusLabel"] == "In progress" and r["lastEdited"] for r in others)
    assert all(r["status"] == "not_started" for r in by_param(a, OTHER).values())
    ready(a)
    decide(a, "finalized")
    assert {r["status"] for r in by_param(a, SID).values()} == {"finalized"}


def test_reviewers_never_see_each_others_status(store):
    a, b = make(store, who=A), make(store, who=B)
    ready(a)
    decide(a, "finalized")
    b.put(f"/logger-review/api/submissions/{OTHER}/review", json=draft())
    assert items(a)[str(SID)]["status"] == "finalized" and items(a)[str(OTHER)]["status"] == "not_started"
    assert items(b)[str(SID)]["status"] == "not_started" and items(b)[str(OTHER)]["status"] == "in_progress"
    assert {r["status"] for r in by_param(b, SID).values()} == {"not_started"} and items(b)[str(SID)]["lastEdited"] is None


def test_rejected_and_other_decisions_map_to_four_statuses(store):
    a = make(store, who=A)
    assert a.post(f"/logger-review/api/submissions/{SID}/decision", json={"decision": "rejected", "note": "bad"}).status_code == 200
    assert {r["status"] for r in by_param(a, SID).values()} == {"rejected"} and items(a)[str(SID)]["statusLabel"] == "Rejected"
    store.reviews[(OTHER, A)] = {**store.reviews[(SID, A)], "status": "needs_another_qa"}
    row = items(a)[str(OTHER)]
    assert row["status"] == "in_progress" and row["decision"] == "needs_another_qa"
    assert set(lr.DIRECTORY_STATUS.values()) == {"not_started", "in_progress", "finalized", "rejected"}


def test_only_open_submissions_are_listed(store):
    c = limited(store, [SID])
    assert {i["submissionId"] for i in c.get(URL).get_json()["items"]} == {str(SID)}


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
