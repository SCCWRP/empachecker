"""Periods and the remove-failing-points switch can be limited to some parameters, and each period has its own note."""
import json
import re
from contextlib import contextmanager

import pytest
from sqlalchemy.exc import ProgrammingError

from proj.logger_review_lib import store as st, validation
from proj.logger_review_lib.validation import ValidationError
from test_api import A, B, SID, decide, draft, make, ready, series_keys, store, raw  # noqa: F401  (fixtures)

URL = f"/logger-review/api/submissions/{SID}"
T1, T2 = "2025-06-28T00:00:00", "2025-06-28T06:00:00"


# ---- validation

def test_scope_is_sorted_unique_and_optional():
    out = validation.periods([{"start": T1, "end": T2, "parameters": ["pressure", "do", "do"], "note": "algae"},
                              {"start": T1, "end": T2}, {"start": T1, "end": T2, "parameters": None, "note": "  "}], "p")
    assert out[0] == {"start": T1, "end": T2, "parameters": ["do", "pressure"], "note": "algae"}
    assert out[1] == {"start": T1, "end": T2} and out[2] == {"start": T1, "end": T2}   # defaults stay out of the payload


@pytest.mark.parametrize("bad", [[], "do", [1], ["DO"], ["do; drop"], ["a"] * 0 + [""], [None]])
def test_bad_scopes_are_rejected(bad):
    with pytest.raises(ValidationError):
        validation.periods([{"start": T1, "end": T2, "parameters": bad}], "p")


def test_bad_notes_are_rejected():
    for note in (5, ["x"], "x" * 1001):
        with pytest.raises(ValidationError):
            validation.periods([{"start": T1, "end": T2, "note": note}], "p")


def test_one_reading_period_is_valid():
    assert validation.periods([{"start": T1, "end": T1, "parameters": ["do"]}], "p") == [{"start": T1, "end": T1, "parameters": ["do"]}]


def test_remove_fails_parameters_in_the_draft():
    body = {"notes": "", "removeFails": True, "removedPeriods": [], "keptPeriods": []}
    assert validation.review_body(body)["removeFailsParameters"] is None
    assert validation.review_body({**body, "removeFailsParameters": ["pressure", "h2otemp"]})["removeFailsParameters"] == ["h2otemp", "pressure"]
    with pytest.raises(ValidationError):
        validation.review_body({**body, "removeFailsParameters": []})


# ---- API: saved, returned, separate per reviewer

def test_scope_and_note_round_trip_and_stay_with_the_reviewer(store):
    a, b = make(store, who=A), make(store, who=B)
    periods = [{"start": T1, "end": T2, "parameters": ["h2otemp"], "note": "fouled probe"}, {"start": "2025-06-29T00:00:00", "end": "2025-06-29T01:00:00"}]
    r = a.put(URL + "/review", json=draft(removedPeriods=periods, removeFails=True, removeFailsParameters=["pressure"]))
    review = r.get_json()["review"]
    assert review["removedPeriods"] == periods and review["removeFailsParameters"] == ["pressure"] and review["periodScopeSupported"] is True
    assert a.get(URL).get_json()["review"]["removedPeriods"][0]["note"] == "fouled probe"
    other = b.get(URL).get_json()["review"]
    assert other["removedPeriods"] == [] and other["removeFailsParameters"] is None
    b.put(URL + "/review", json=draft(removedPeriods=[{"start": T1, "end": T2, "note": "other"}]))
    assert a.get(URL).get_json()["review"]["removedPeriods"] == periods


def test_empty_scope_is_refused_by_the_api(store):
    r = make(store).put(URL + "/review", json=draft(removedPeriods=[{"start": T1, "end": T2, "parameters": []}]))
    assert r.status_code == 400 and r.get_json()["error"]["code"] == "invalid_input"


def test_old_clients_without_the_new_fields_still_save(store):
    c = make(store)
    assert c.put(URL + "/review", json=draft(removedPeriods=[{"start": T1, "end": T2}])).status_code == 200
    assert c.get(URL).get_json()["review"]["removeFailsParameters"] is None


# ---- finalization applies a scope only to its parameters

def nulls(store, user=A):
    rows = store.final[(SID, user)]
    return {p: sum(1 for r in rows if r["raw_" + p] is None) for p in ("h2otemp", "specific_conductivity", "pressure")}


def test_finalize_applies_a_scoped_period_only_to_its_parameters(store, raw):
    c = make(store)
    stamps = sorted(r["samplecollectiontimestamp"] for r in raw[SID])
    ready(c, removedPeriods=[{"start": stamps[0], "end": stamps[9], "parameters": ["h2otemp"]},
                            {"start": stamps[20], "end": stamps[20]}])
    assert decide(c, "finalized").status_code == 200
    assert nulls(store) == {"h2otemp": 11, "specific_conductivity": 1, "pressure": 1}
    first = store.final[(SID, A)][0]
    assert first["raw_h2otemp_qcflag_human"] == -3 and first["raw_pressure"] is not None and first.get("raw_pressure_qcflag_human") != -3
    assert store.reviews[(SID, A)]["removedPeriods"][0]["parameters"] == ["h2otemp"]


def test_finalize_remove_fails_for_chosen_parameters(store, raw):
    c = make(store)
    tight = {k: {"range": {"fail_min": None, "suspect_min": None, "suspect_max": None, "fail_max": -100000.0}} for k in series_keys(c)}
    ready(c, removeFails=True, removeFailsParameters=["pressure"], thresholds=tight)
    assert decide(c, "finalized").status_code == 200
    assert nulls(store) == {"h2otemp": 0, "specific_conductivity": 0, "pressure": 360}
    ready(c, removeFails=True, thresholds=tight)
    decide(c, "finalized")
    assert nulls(store) == {"h2otemp": 360, "specific_conductivity": 360, "pressure": 360}


def test_scoped_removal_of_one_reviewer_does_not_touch_the_other(store, raw):
    a, b = make(store, who=A), make(store, who=B)
    stamps = sorted(r["samplecollectiontimestamp"] for r in raw[SID])
    ready(a, removedPeriods=[{"start": stamps[0], "end": stamps[-1], "parameters": ["pressure"]}])
    ready(b)
    decide(a, "finalized")
    decide(b, "finalized")
    assert nulls(store, A)["pressure"] == 360 and nulls(store, A)["h2otemp"] == 0
    assert nulls(store, B) == {"h2otemp": 0, "specific_conductivity": 0, "pressure": 0}


def test_related_removals_carry_their_scope(store, raw):
    other = 1729879198
    store.reviews[(other, A)] = {"status": "draft", "notes": "", "removeFails": False, "thresholds": None, "reviewedParameters": [],
                                 "removedPeriods": [{"start": T1, "end": T2, "parameters": ["pressure"]}], "keptPeriods": [], "reviewerEmail": None}
    items = make(store).get(URL + "/related-removals").get_json()["items"]
    assert items and items[0]["parameters"] == ["pressure"]


# ---- store: SQL and the fallback while the columns are missing

def split_sql(sql):
    cols = re.search(r"INSERT INTO \S+ \((.*?)\)\s*VALUES \((.*)\)", sql, re.S)
    return [c.strip() for c in cols.group(1).split(",")], re.findall(r":(\w+)", cols.group(2))


def test_every_insert_variant_has_a_value_for_every_column():
    for variants in (st.UPSERT_REVIEW, st.INSERT_PERIOD):
        for (reviewed, owner, scope), sql in variants.items():
            cols, params = split_sql(sql.split("ON CONFLICT")[0])
            assert len(cols) == len(params) + sql.split("ON CONFLICT")[0].count("now()"), (reviewed, owner, scope)
            assert ("remove_fails_parameters" in cols or "parameters" in cols) == scope
            assert ("owner_email" in cols) == owner
            if "reviewed_parameters" in sql:
                assert reviewed
    assert "parameters" in st.SQL_INSERT_PERIOD and ":note" in st.SQL_INSERT_PERIOD
    assert "remove_fails_parameters = EXCLUDED.remove_fails_parameters" in st.SQL_UPSERT_REVIEW
    assert "remove_fails_parameters" not in st.UPSERT_REVIEW[(True, True, False)]
    assert "parameters, note" not in st.INSERT_PERIOD[(True, True, False)]


def test_read_variants_drop_only_what_is_missing():
    full = st.GET_PERIODS[(True, True, True)]
    assert "parameters, note" in full and "owner_email = :owner" in full
    assert "parameters" not in st.GET_PERIODS[(True, True, False)] and "owner_email = :owner" in st.GET_PERIODS[(True, True, False)]
    assert "owner_email" not in st.GET_PERIODS[(True, False, True)] and "parameters, note" in st.GET_PERIODS[(True, False, True)]
    related = st.RELATED_REMOVALS[(True, True, False)]
    assert "p.parameters" not in related and "hits.parameters" not in related and "p.owner_email = :owner" in related
    assert "hits.parameters" in st.RELATED_REMOVALS[(True, True, True)]
    assert "remove_fails_parameters" in st.GET_REVIEW[(True, True, True)] and "remove_fails_parameters" not in st.GET_REVIEW[(True, True, False)]


class Missing(Exception):
    def __init__(self, message):
        super().__init__({"C": "42703", "M": message})


class Result:
    def __init__(self, rows):
        self.rows = rows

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
        if not self.engine.has_scope:
            for name, message in (("remove_fails_parameters", 'column "remove_fails_parameters" of relation "tbl_wq_logger_review_test" does not exist'),
                                  ("parameters, note", 'column "parameters" of relation "tbl_wq_logger_review_period_test" does not exist'),
                                  ("hits.parameters", "column p.parameters does not exist")):
                if name in sql or "p.parameters" in sql:
                    raise ProgrammingError(sql, params, Missing(message))
        if sql.lstrip().startswith("SELECT status"):
            row = {"status": "draft", "notes": "", "remove_fails": True, "thresholds": None, "reviewer_email": None, "reviewed_date": None,
                   "second_reviewer_email": None, "second_reviewed_date": None, "finalized_date": None, "last_edited_date": None,
                   "reviewed_parameters": "[]"}
            if "remove_fails_parameters" in sql:
                row["remove_fails_parameters"] = '["pressure"]'
            return Result([row])
        if sql.lstrip().startswith("SELECT period_type"):
            from datetime import datetime
            row = {"period_type": "remove", "period_start": datetime(2025, 6, 28), "period_end": datetime(2025, 6, 28, 6)}
            if "parameters" in sql:
                row.update(parameters='["h2otemp"]', note="algae")
            return Result([row])
        return Result([])


class Engine:
    def __init__(self, has_scope):
        self.has_scope, self.log, self.commits, self.rollbacks = has_scope, [], 0, 0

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


REVIEW = {"notes": "n", "removeFails": True, "removeFailsParameters": ["pressure"], "thresholds": None, "reviewedParameters": [],
          "removedPeriods": [{"start": T1, "end": T2, "parameters": ["h2otemp"], "note": "algae"}, {"start": T1, "end": T2}],
          "keptPeriods": [{"start": T1, "end": T1, "parameters": ["do"]}]}


@pytest.fixture(autouse=True)
def fresh_state():
    st.reset_column_state()
    yield
    st.reset_column_state()


def test_columns_present_store_and_read_scope_and_note():
    e = Engine(True)
    s = st.Store(e)
    s.save_draft(5, REVIEW, "u")
    inserts = [(q, p) for q, p in e.log if q.lstrip().startswith(f"INSERT INTO {st.PERIOD}")]
    (sql, rows), = inserts
    assert "parameters, note" in sql
    assert [(r["period_type"], r["parameters"], r["note"]) for r in rows] == [
        ("remove", '["h2otemp"]', "algae"), ("remove", None, None), ("good", '["do"]', None)]
    review_sql, review_params = next((q, p) for q, p in e.log if q.lstrip().startswith(f"INSERT INTO {st.REVIEW}"))
    assert review_params["remove_fails_parameters"] == '["pressure"]'
    got = s.get_review(5)
    assert got["removeFailsParameters"] == ["pressure"] and got["removedPeriods"][0]["parameters"] == ["h2otemp"] and got["removedPeriods"][0]["note"] == "algae"
    assert not st.scope_columns_missing()


def test_missing_scope_columns_fall_back_to_all_parameters_once(caplog):
    e = Engine(False)
    s = st.Store(e)
    with caplog.at_level("WARNING"):
        s.save_draft(5, REVIEW, "u")
    assert st.scope_columns_missing() and any("parameter scope columns" in r.message for r in caplog.records)
    assert e.rollbacks >= 1 and e.commits == 1
    final_inserts = [(q, p) for q, p in e.log if q.lstrip().startswith("INSERT INTO")]
    sql, params = final_inserts[-1][0], final_inserts[-1][1]
    assert "parameters" not in sql.replace("reviewed_parameters", "") and "note" not in sql
    before = len(e.log)
    s.save_draft(5, REVIEW, "u")            # later saves go straight to the old statements: no failed attempt
    assert e.rollbacks == 1 and not any("remove_fails_parameters" in q for q, _ in e.log[before:])
    got = s.get_review(5)
    assert got["removeFailsParameters"] is None and got["removedPeriods"] == [{"start": "2025-06-28T00:00:00", "end": "2025-06-28T06:00:00"}]


def test_a_missing_reviewed_column_is_not_mistaken_for_a_missing_scope_column():
    exc = ProgrammingError("x", {}, Missing('column "reviewed_parameters" of relation "t" does not exist'))
    assert not st._is_missing_scope_column(exc) and st._is_missing_reviewed_column(exc)
    for message in ('column "parameters" of relation "t" does not exist', 'column p.parameters does not exist',
                    'column "note" of relation "t" does not exist', 'column "remove_fails_parameters" of relation "t" does not exist'):
        assert st._is_missing_scope_column(ProgrammingError("x", {}, Missing(message))), message
    for message in ('column "notes" of relation "t" does not exist', 'column "owner_email" of relation "t" does not exist'):
        assert not st._is_missing_scope_column(ProgrammingError("x", {}, Missing(message))), message


def test_api_reports_the_scope_columns_are_missing(store):
    st._scope["present"] = False
    c = make(store)
    review = c.put(URL + "/review", json=draft()).get_json()["review"]
    assert review["periodScopeSupported"] is False
    assert c.get(URL).get_json()["review"]["periodScopeSupported"] is False


# ---- one flagged point marked good: a one-reading good period for one parameter

def test_one_point_marked_good_for_one_parameter_survives_finalization(store, raw):
    c = make(store)
    tight = {k: {"range": {"fail_min": None, "suspect_min": None, "suspect_max": None, "fail_max": -100000.0}} for k in series_keys(c)}
    stamp = sorted(r["samplecollectiontimestamp"] for r in raw[SID])[7]
    ready(c, removeFails=True, thresholds=tight, keptPeriods=[{"start": stamp, "end": stamp, "parameters": ["h2otemp"]}])
    assert decide(c, "finalized").status_code == 200
    assert nulls(store) == {"h2otemp": 359, "specific_conductivity": 360, "pressure": 360}
    kept = next(r for r in store.final[(SID, A)] if r["samplecollectiontimestamp"] == stamp)
    assert kept["raw_h2otemp"] is not None and kept["raw_pressure"] is None
    saved = c.get(URL).get_json()["review"]["keptPeriods"]
    assert saved == [{"start": stamp, "end": stamp, "parameters": ["h2otemp"]}]
