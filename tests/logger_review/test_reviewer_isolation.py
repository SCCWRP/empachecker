"""Two reviewers on the same submission keep separate drafts, periods and final rows."""
from contextlib import contextmanager

import pytest
from sqlalchemy.exc import ProgrammingError

from proj.logger_review_lib import store as st
from test_api import A, B, SID, decide, draft, make, ready, series_keys, store, raw  # noqa: F401  (fixtures)

URL = f"/logger-review/api/submissions/{SID}"
P1 = {"start": "2025-06-28T00:00:00", "end": "2025-06-28T06:00:00"}
P2 = {"start": "2025-06-29T00:00:00", "end": "2025-06-29T01:00:00"}


def review_of(client):
    return client.get(URL).get_json()["review"]


def test_drafts_notes_periods_and_thresholds_are_separate(store):
    a, b = make(store, who=A), make(store, who=B)
    a.put(URL + "/review", json=draft(notes="jan", removedPeriods=[P1], removeFails=True))
    b.put(URL + "/review", json=draft(notes="nicholas", keptPeriods=[P2]))
    ra, rb = review_of(a), review_of(b)
    assert (ra["notes"], ra["removedPeriods"], ra["keptPeriods"], ra["removeFails"]) == ("jan", [P1], [], True)
    assert (rb["notes"], rb["removedPeriods"], rb["keptPeriods"], rb["removeFails"]) == ("nicholas", [], [P2], False)
    a.put(URL + "/review", json=draft(notes="jan again", removedPeriods=[]))
    assert review_of(b)["notes"] == "nicholas" and review_of(b)["keptPeriods"] == [P2]


def test_a_reviewer_who_has_not_started_sees_no_review(store):
    make(store, who=A).put(URL + "/review", json=draft(notes="jan", removedPeriods=[P1]))
    r = review_of(make(store, who=B))
    assert r["exists"] is False and r["removedPeriods"] == [] and r["notes"] == "" and r["reviewedParameters"] == []


def test_reviewed_parameters_and_finalize_are_separate(store):
    a, b = make(store, who=A), make(store, who=B)
    keys = series_keys(a)
    ready(a)
    assert decide(a, "finalized").status_code == 200
    assert review_of(a)["status"] == "finalized"
    assert review_of(b)["status"] == "draft" and review_of(b)["reviewedParameters"] == []
    assert decide(b, "finalized").status_code == 409                    # B has reviewed nothing yet
    b.put(URL + "/review", json=draft(reviewedParameters=keys[:1]))
    assert review_of(a)["reviewedParameters"] == keys                   # B's edit does not touch A's


def test_final_rows_are_kept_per_reviewer(store):
    a, b = make(store, who=A), make(store, who=B)
    ready(a)
    ready(b, removedPeriods=[{"start": "2025-06-27T06:00:00", "end": "2025-06-27T06:00:00"}])
    decide(a, "finalized")
    decide(b, "finalized")
    assert len(store.final[(SID, A)]) == 360 and len(store.final[(SID, B)]) == 360
    assert store.final[(SID, A)][0]["raw_h2otemp"] is not None
    assert store.final[(SID, B)][0]["raw_h2otemp"] is None
    # A reopening removes only A's final rows
    a.put(URL + "/review", json=draft(notes="changed"))
    assert (SID, A) not in store.final and len(store.final[(SID, B)]) == 360
    assert review_of(b)["status"] == "finalized"


def test_one_reviewer_removing_everything_does_not_blank_the_other(store, raw):
    a, b = make(store, who=A), make(store, who=B)
    everything = {"start": raw[SID][0]["samplecollectiontimestamp"], "end": raw[SID][-1]["samplecollectiontimestamp"]}
    ready(a, removedPeriods=[everything])
    decide(a, "finalized")
    ready(b)
    decide(b, "finalized")
    assert all(r["raw_h2otemp"] is None for r in store.final[(SID, A)])
    assert all(r["raw_h2otemp"] is not None for r in store.final[(SID, B)])


def test_list_status_is_the_signed_in_reviewers(store):
    a, b = make(store, who=A), make(store, who=B)
    ready(a)
    decide(a, "finalized")
    status = lambda c: {i["submissionId"]: i["status"] for i in c.get("/logger-review/api/submissions").get_json()["items"]}[str(SID)]
    assert status(a) == "finalized" and status(b) == "not_reviewed"
    assert [i["submissionId"] for i in b.get("/logger-review/api/submissions?status=finalized").get_json()["items"]] == []
    assert [i["submissionId"] for i in a.get("/logger-review/api/submissions?status=finalized").get_json()["items"]] == [str(SID)]


def test_removed_from_other_submissions_shows_only_my_removals(store):
    other = 1729879198
    store.reviews[(other, B)] = {"status": "finalized", "notes": "", "removeFails": False, "thresholds": None,
                                 "reviewedParameters": [], "removedPeriods": [P1], "keptPeriods": [], "reviewerEmail": B}
    assert make(store, who=A).get(URL + "/related-removals").get_json() == {"items": []}
    mine = make(store, who=B).get(URL + "/related-removals").get_json()["items"]
    assert [i["submissionId"] for i in mine] == [other]


# ---- SQL level: owner keys and the fallback while the database change is pending

class Missing(Exception):
    def __init__(self, column="owner_email"):
        super().__init__({"C": "42703", "M": f'column "{column}" of relation "tbl_wq_logger_review_test" does not exist'})


class Result:
    def __init__(self, rows=()):
        self.rows = list(rows)

    def mappings(self):
        return self

    def first(self):
        return self.rows[0] if self.rows else None

    def all(self):
        return self.rows


class Conn:
    def __init__(self, engine):
        self.engine = engine

    def execute(self, clause, params=None):
        sql = str(clause)
        self.engine.log.append((sql, params))
        if not self.engine.has_owner and "owner_email" in sql:
            # the real error text carries the whole statement, which also names reviewed_parameters
            raise ProgrammingError(sql, params, Missing())
        if sql.lstrip().startswith("SELECT status"):
            return Result([{"status": "draft", "notes": "", "remove_fails": False, "thresholds": None,
                            "reviewed_parameters": "[]", "reviewer_email": None, "reviewed_date": None,
                            "second_reviewer_email": None, "second_reviewed_date": None, "finalized_date": None,
                            "last_edited_date": None}])
        return Result()


class Engine:
    def __init__(self, has_owner):
        self.has_owner, self.log, self.commits, self.rollbacks = has_owner, [], 0, 0

    @contextmanager
    def begin(self):
        try:
            yield Conn(self)
            self.commits += 1
        except BaseException:
            self.rollbacks += 1
            raise

    @contextmanager
    def connect(self):
        yield Conn(self)


REVIEW = {"notes": "n", "removeFails": False, "removedPeriods": [P1], "keptPeriods": [], "thresholds": None,
          "reviewedParameters": ["a|b"]}
FINAL_ROWS = [{"objectid": 1, "submissionid": 5, "raw_h2otemp": 1.0}]


@pytest.fixture(autouse=True)
def fresh_state():
    st.reset_column_state()
    yield
    st.reset_column_state()


def test_every_review_statement_is_keyed_by_the_owner():
    for sql in (st.SQL_UPSERT_REVIEW, st.SQL_UPSERT_REVIEW_LEGACY):
        assert "ON CONFLICT (submissionid, owner_email)" in sql and ":owner" in sql
    assert "owner_email = :owner" in st.SQL_GET_REVIEW and "owner_email = :owner" in st.SQL_GET_PERIODS
    assert "p.owner_email = :owner" in st.SQL_RELATED_REMOVALS and "rv.owner_email = :owner" in st.SQL_RELATED_REMOVALS
    assert "owner_email" in st.SQL_INSERT_PERIOD
    for sql in (st.SQL_UPSERT_REVIEW_UNOWNED, st.SQL_UPSERT_REVIEW_LEGACY_UNOWNED, st.SQL_DELETE_FINAL_UNOWNED,
                st.SQL_INSERT_PERIOD_UNOWNED, st.SQL_GET_REVIEW_UNOWNED, st.SQL_RELATED_REMOVALS_UNOWNED):
        assert "owner" not in sql
    assert "ON CONFLICT (submissionid) DO UPDATE" in st.SQL_UPSERT_REVIEW_UNOWNED
    assert "reviewed_parameters" not in st.SQL_UPSERT_REVIEW_LEGACY_UNOWNED and "reviewed_parameters" in st.SQL_UPSERT_REVIEW_UNOWNED


def test_owner_present_writes_the_owner_everywhere_including_final_rows():
    e = Engine(True)
    s = st.Store(e)
    s.save_decision(5, REVIEW, "b@x.org", {"status": "finalized", "finalized_date": "2026-12-14T10:00:00+00:00"}, FINAL_ROWS)
    sqls = [q for q, _ in e.log]
    assert any("INSERT INTO " + st.REVIEW in q for q in sqls)
    assert all(p["owner"] == "b@x.org" for q, p in e.log if ":owner" in q and isinstance(p, dict))
    final = [(q, p) for q, p in e.log if q.startswith(f"INSERT INTO {st.FINAL}")]
    assert final and "owner_email" in final[0][0] and final[0][1][0]["c_owner_email"] == "b@x.org"
    delete = [p for q, p in e.log if q.startswith(f"DELETE FROM {st.FINAL}")]
    assert delete == [{"sid": 5, "owner": "b@x.org"}]
    assert not st.owner_scope_missing()


def test_pending_database_change_falls_back_to_the_old_statements_and_still_saves(caplog):
    e = Engine(False)
    s = st.Store(e)
    with caplog.at_level("WARNING"):
        s.save_decision(5, REVIEW, "b@x.org", {"status": "finalized", "finalized_date": "2026-12-14T10:00:00+00:00"}, FINAL_ROWS)
    assert st.owner_scope_missing() and not st.reviewed_column_missing()
    assert e.rollbacks == 1 and e.commits == 1
    assert any("owner_email" in r.message for r in caplog.records)
    after = e.log[e.log.index(next(x for x in e.log if "owner_email" in x[0])) + 1:]
    assert not any("owner_email" in q for q, _ in after)
    final = [(q, p) for q, p in e.log if q.startswith(f"INSERT INTO {st.FINAL}")]
    assert final and "owner_email" not in final[0][0] and "c_owner_email" not in final[0][1][0]
    # reads work too, with no new failed attempt
    before = e.rollbacks
    assert s.get_review(5, "b@x.org")["status"] == "draft"
    assert s.related_removals(5, "b@x.org") == []
    assert e.rollbacks == before


def test_read_falls_back_when_owner_column_is_missing():
    e = Engine(False)
    r = st.Store(e).get_review(5, "b@x.org")
    assert r["status"] == "draft" and st.owner_scope_missing()


def test_a_missing_reviewed_parameters_error_is_not_mistaken_for_owner_email():
    # the SQLAlchemy message appends the statement, which names owner_email; only the database text counts
    exc = ProgrammingError("INSERT ... owner_email ...", {}, Missing("reviewed_parameters"))
    assert st._is_missing_reviewed_column(exc) and not st._is_missing_owner_column(exc)
    exc = ProgrammingError("INSERT ... reviewed_parameters ...", {}, Missing("owner_email"))
    assert st._is_missing_owner_column(exc) and not st._is_missing_reviewed_column(exc)
