"""All SQL. Raw and tracking tables are only read. Writes touch only the three review tables.

The write statements are module constants (and final_insert_sql) so tests can check them as text.
Every value is a bound parameter. The only text built dynamically is the final-table column
list, and it is checked against a strict name pattern.
"""
import json
import re
import logging
from contextlib import contextmanager
from datetime import datetime, timezone

from sqlalchemy import bindparam, text
from sqlalchemy.exc import ProgrammingError

RAW = "sde.tbl_wq_logger_raw"
# Testing phase: while Jan and Nicholas test the app, reviews, periods and final rows go to throwaway
# *_test copies (database-admin/db/empa/logger-review-test-tables/). Set TEST_SUFFIX = "" to use the
# real tables once both of them give an OK.
TEST_SUFFIX = "_test"
REVIEW = "sde.tbl_wq_logger_review" + TEST_SUFFIX
PERIOD = "sde.tbl_wq_logger_review_period" + TEST_SUFFIX
FINAL = "sde.tbl_wq_logger_final" + TEST_SUFFIX
THRESHOLD = "sde.lu_wq_logger_qc_threshold"   # default thresholds, read only by the app
CHUNK = 2000
MIN_DATA_DATE = "2023-01-01"   # only submissions with a reading on or after this date are reviewed
COLUMN = re.compile(r"^[a-z_][a-z0-9_]*$")


log = logging.getLogger(__name__)


class ReviewTablesMissing(Exception):
    pass


# The reviewed_parameters column is new. Until it exists in the database the store falls back to the
# statements without it (the *_LEGACY ones). None = not known yet, True = column works, False = missing.
_column = {"present": None}
# Same idea for owner_email, the signed-in reviewer who owns a review, its periods and its final rows
# (database-admin/db/empa/logger-review-reviewer-key/). Until that column and the (submissionid, owner_email)
# keys exist, the store falls back to the old statements keyed by submissionid alone, so reviewers share
# one record per submission, as before. None = not known yet, True = column works, False = missing.
_owner = {"present": None}
# Same idea for the parameter scope columns (database-admin/db/empa/logger-review-period-parameters/): parameters and
# note on the period table, remove_fails_parameters on the review table. Until they exist every period applies to all
# parameters and period notes and the remove-fails scope are not stored. None = not known yet, True = works, False = missing.
_scope = {"present": None}


def reviewed_column_missing():
    """True once an undefined-column error showed that reviewed_parameters does not exist yet."""
    return _column["present"] is False


def owner_scope_missing():
    """True once an undefined-column error showed that owner_email does not exist yet (reviewers share records)."""
    return _owner["present"] is False


def scope_columns_missing():
    """True once an undefined-column error showed that the parameter scope columns do not exist yet."""
    return _scope["present"] is False


def reset_column_state():
    _column["present"] = None
    _owner["present"] = None
    _scope["present"] = None


SQL_UPSERT_REVIEW = f"""
INSERT INTO {REVIEW} (submissionid, owner_email, status, notes, remove_fails, remove_fails_parameters, thresholds, reviewed_parameters,
                      reviewer_email, reviewed_date, second_reviewer_email, second_reviewed_date,
                      finalized_date, created_user, last_edited_user, last_edited_date)
VALUES (:sid, :owner, :status, :notes, :remove_fails, CAST(:remove_fails_parameters AS jsonb), CAST(:thresholds AS jsonb), CAST(:reviewed_parameters AS jsonb),
        :reviewer_email, CAST(:reviewed_date AS timestamptz), :second_reviewer_email,
        CAST(:second_reviewed_date AS timestamptz), CAST(:finalized_date AS timestamptz), :user, :user, now())
ON CONFLICT (submissionid, owner_email) DO UPDATE SET
    status = EXCLUDED.status, notes = EXCLUDED.notes, remove_fails = EXCLUDED.remove_fails,
    remove_fails_parameters = EXCLUDED.remove_fails_parameters, thresholds = EXCLUDED.thresholds, reviewed_parameters = EXCLUDED.reviewed_parameters, reviewer_email = EXCLUDED.reviewer_email,
    reviewed_date = EXCLUDED.reviewed_date, second_reviewer_email = EXCLUDED.second_reviewer_email,
    second_reviewed_date = EXCLUDED.second_reviewed_date, finalized_date = EXCLUDED.finalized_date,
    last_edited_user = EXCLUDED.last_edited_user, last_edited_date = now()
"""


def _without_reviewed(sql):
    """The statement without reviewed_parameters, used while that column is missing in the database."""
    return sql.replace(" reviewed_parameters,", "", 1).replace(" CAST(:reviewed_parameters AS jsonb),", "", 1) \
        .replace(" reviewed_parameters = EXCLUDED.reviewed_parameters,", "", 1)


def _without_owner(sql):
    """The statement keyed by submissionid alone, used while owner_email is missing in the database."""
    return sql.replace(" owner_email,", "", 1).replace(" :owner,", "", 1) \
        .replace("ON CONFLICT (submissionid, owner_email)", "ON CONFLICT (submissionid)", 1)


def _without_scope(sql):
    """The statement without the parameter scope columns, used while they are missing in the database."""
    return sql.replace(" remove_fails_parameters,", "", 1).replace(" CAST(:remove_fails_parameters AS jsonb),", "", 1) \
        .replace(" remove_fails_parameters = EXCLUDED.remove_fails_parameters,", "", 1) \
        .replace(" parameters, note,", "", 1).replace(" CAST(:parameters AS jsonb), :note,", "", 1) \
        .replace(", remove_fails_parameters", "", 1).replace(", parameters, note", "", 1) \
        .replace(", p.parameters", "", 1).replace(", hits.parameters", "", 1)


def _read_without_owner(sql):
    return sql.replace(" AND owner_email = :owner", "", 1).replace(" AND p.owner_email = :owner", "", 1) \
        .replace(" AND rv.owner_email = :owner", "", 1)


def _variants(sql, no_owner=_without_owner):
    """{(with reviewed_parameters, with owner_email, with scope columns): statement} for one full statement."""
    out = {}
    for reviewed in (True, False):
        for owner in (True, False):
            for scope in (True, False):
                v = sql
                v = v if reviewed else _without_reviewed(v)
                v = v if owner else no_owner(v)
                v = v if scope else _without_scope(v)
                out[(reviewed, owner, scope)] = v
    return out


SQL_UPSERT_REVIEW_LEGACY = _without_reviewed(SQL_UPSERT_REVIEW)
SQL_UPSERT_REVIEW_UNOWNED = _without_owner(SQL_UPSERT_REVIEW)
SQL_UPSERT_REVIEW_LEGACY_UNOWNED = _without_owner(SQL_UPSERT_REVIEW_LEGACY)
UPSERT_REVIEW = _variants(SQL_UPSERT_REVIEW)
SQL_DELETE_PERIODS = f"DELETE FROM {PERIOD} WHERE submissionid = :sid AND owner_email = :owner"
SQL_DELETE_PERIODS_UNOWNED = f"DELETE FROM {PERIOD} WHERE submissionid = :sid"
SQL_INSERT_PERIOD = (f"INSERT INTO {PERIOD} (submissionid, owner_email, period_type, period_start, period_end, parameters, note, created_user) "
                     "VALUES (:sid, :owner, :period_type, CAST(:period_start AS timestamp), CAST(:period_end AS timestamp), "
                     "CAST(:parameters AS jsonb), :note, :user)")
SQL_INSERT_PERIOD_UNOWNED = _without_owner(SQL_INSERT_PERIOD)
INSERT_PERIOD = _variants(SQL_INSERT_PERIOD)
SQL_DELETE_FINAL = f"DELETE FROM {FINAL} WHERE submissionid = :sid AND owner_email = :owner"
SQL_DELETE_FINAL_UNOWNED = f"DELETE FROM {FINAL} WHERE submissionid = :sid"
WRITE_SQL = (*dict.fromkeys(UPSERT_REVIEW.values()), SQL_DELETE_PERIODS, SQL_DELETE_PERIODS_UNOWNED,
             *dict.fromkeys(INSERT_PERIOD.values()), SQL_DELETE_FINAL, SQL_DELETE_FINAL_UNOWNED)

# ---- unit review (sde.tbl_wq_logger_unit_review, one row per flagged sensor series)
UNIT = "sde.tbl_wq_logger_unit_review"
# A refresh inserts newly flagged series and updates the numbers of known ones. It never touches
# correct_unit, reviewer_email or reviewed_date.
SQL_UPSERT_UNIT_FLAG = f"""
INSERT INTO {UNIT} (series_key, submissionid, siteid, stationno, sensortype, sensorid, parameter, recorded_unit,
                    n_values, series_mean, usual_mean, ratio, flagged, last_checked_date, created_user, last_edited_user)
VALUES (:key, :submissionid, :siteid, :stationno, :sensortype, :sensorid, :parameter, :unit,
        :n, :mean, :usual_mean, :ratio, true, CAST(:checked_at AS timestamptz), :user, :user)
ON CONFLICT (series_key) DO UPDATE SET
    n_values = EXCLUDED.n_values, series_mean = EXCLUDED.series_mean, usual_mean = EXCLUDED.usual_mean,
    ratio = EXCLUDED.ratio, flagged = true, last_checked_date = EXCLUDED.last_checked_date
"""
# Series that were flagged before but not in this refresh. Rows are kept, only the flag is cleared.
SQL_UNFLAG_UNIT = (f"UPDATE {UNIT} SET flagged = false, last_checked_date = CAST(:checked_at AS timestamptz) "
                   "WHERE flagged AND last_checked_date < CAST(:checked_at AS timestamptz)")
SQL_SAVE_UNIT = (f"UPDATE {UNIT} SET correct_unit = :correct_unit, reviewer_email = :reviewer_email, "
                 "reviewed_date = CAST(:reviewed_date AS timestamptz), last_edited_user = :user, last_edited_date = now() "
                 "WHERE objectid = :objectid")
UNIT_WRITE_SQL = (SQL_UPSERT_UNIT_FLAG, SQL_UNFLAG_UNIT, SQL_SAVE_UNIT)


# Removal periods saved by the same reviewer in their other submissions' reviews at the same estuary (main
# siteid of this submission) that overlap this submission's reading range. Other reviewers' removals are not shown. Periods are filtered first, then the raw table is probed
# once per candidate submission through the submissionid index. Any review status, open or not.
SQL_RELATED_REMOVALS = f"""
WITH r AS (SELECT siteid, samplecollectiontimestamp AS ts FROM {RAW} WHERE submissionid = :sid),
span AS (SELECT min(ts) AS lo, max(ts) AS hi FROM r),
site AS (SELECT siteid FROM r WHERE siteid IS NOT NULL GROUP BY siteid ORDER BY count(*) DESC, siteid LIMIT 1),
hits AS (
  SELECT p.submissionid, p.period_start, p.period_end, p.parameters FROM {PERIOD} p, span
  WHERE p.period_type = 'remove' AND p.submissionid <> :sid AND p.owner_email = :owner
    AND p.period_start <= span.hi AND p.period_end >= span.lo),
cand AS (SELECT DISTINCT submissionid FROM hits),
sensor AS (
  SELECT cand.submissionid, o.sensortype, o.stationno
  FROM cand, site
  CROSS JOIN LATERAL (SELECT x.sensortype, x.stationno FROM {RAW} x
                      WHERE x.submissionid = cand.submissionid AND x.siteid = site.siteid LIMIT 1) o)
SELECT hits.submissionid, sensor.sensortype, sensor.stationno, hits.period_start, hits.period_end, hits.parameters,
       rv.status, rv.reviewer_email
FROM hits JOIN sensor ON sensor.submissionid = hits.submissionid
          JOIN {REVIEW} rv ON rv.submissionid = hits.submissionid AND rv.owner_email = :owner
ORDER BY hits.period_start, hits.period_end, hits.submissionid"""

SQL_RELATED_REMOVALS_UNOWNED = SQL_RELATED_REMOVALS.replace(" AND p.owner_email = :owner", "", 1) \
    .replace(" AND rv.owner_email = :owner", "", 1)
RELATED_REMOVALS = _variants(SQL_RELATED_REMOVALS, _read_without_owner)


def final_insert_sql(columns):
    for c in columns:
        if not COLUMN.match(c):
            raise ValueError("Unexpected column name")
    names = ", ".join(columns + ["review_finalized_date"])
    values = ", ".join([f":c_{c}" for c in columns] + [":finalized_at"])
    return f"INSERT INTO {FINAL} ({names}) VALUES ({values})"


def _detail(exc):
    orig = getattr(exc, "orig", None)
    # psycopg2 keeps the SQLSTATE in pgcode, not in the message; pg8000 puts it in args.
    return " ".join(map(str, getattr(orig, "args", []))) + " " + str(getattr(orig, "pgcode", "") or "") + " " + str(exc)


def _db_detail(exc):
    """Only the database's own error text, not the SQL statement SQLAlchemy appends to its message."""
    orig = getattr(exc, "orig", None)
    if orig is None:
        return str(exc)
    return " ".join(map(str, getattr(orig, "args", []))) + " " + str(getattr(orig, "pgcode", "") or "")


def _is_missing_column(exc, name):
    """Undefined column (42703) naming the column."""
    detail = _db_detail(exc)
    return "42703" in detail and name in detail


def _is_missing_reviewed_column(exc):
    return _is_missing_column(exc, "reviewed_parameters")


def _is_missing_owner_column(exc):
    return _is_missing_column(exc, "owner_email")


SCOPE_COLUMN = re.compile(r"(?<![A-Za-z0-9_])(parameters|note|remove_fails_parameters)(?![A-Za-z0-9_])")


def _is_missing_scope_column(exc):
    """Undefined column (42703) that is one of the new scope columns. reviewed_parameters and notes do not match."""
    detail = _db_detail(exc)
    return "42703" in detail and bool(SCOPE_COLUMN.search(detail))


def _is_missing_table(exc):
    detail = _detail(exc)
    if "42703" in detail:   # undefined column, not a missing table
        return False
    return "42P01" in detail or "does not exist" in detail


@contextmanager
def _guard():
    try:
        yield
    except ProgrammingError as exc:
        if _is_missing_table(exc):
            raise ReviewTablesMissing() from None
        raise


def _note_column_missing():
    if _column["present"] is not False:
        log.warning("sde.tbl_wq_logger_review.reviewed_parameters does not exist yet; saving reviews without it "
                    "and not enforcing the all-parameters-reviewed rule on the server")
    _column["present"] = False


def _note_scope_missing():
    if _scope["present"] is not False:
        log.warning("The parameter scope columns (period parameters and note, review remove_fails_parameters) do not exist "
                    "yet; every period applies to all parameters until database-admin/db/empa/logger-review-period-parameters "
                    "is run")
    _scope["present"] = False


def _note_owner_missing():
    if _owner["present"] is not False:
        log.warning("owner_email does not exist in the review tables yet; reviews, periods and final rows are shared "
                    "by every reviewer until database-admin/db/empa/logger-review-reviewer-key is run")
    _owner["present"] = False


SQL_GET_REVIEW = f"""SELECT status, notes, remove_fails, remove_fails_parameters, thresholds, reviewed_parameters, reviewer_email, reviewed_date,
        second_reviewer_email, second_reviewed_date, finalized_date, last_edited_date
        FROM {REVIEW} WHERE submissionid = :sid AND owner_email = :owner"""
SQL_GET_REVIEW_LEGACY = SQL_GET_REVIEW.replace(" reviewed_parameters,", "", 1)
SQL_GET_REVIEW_UNOWNED = SQL_GET_REVIEW.replace(" AND owner_email = :owner", "", 1)
SQL_GET_REVIEW_LEGACY_UNOWNED = SQL_GET_REVIEW_LEGACY.replace(" AND owner_email = :owner", "", 1)
SQL_GET_PERIODS = (f"SELECT period_type, period_start, period_end, parameters, note FROM {PERIOD} "
                   "WHERE submissionid = :sid AND owner_email = :owner ORDER BY period_start, objectid")
SQL_GET_PERIODS_UNOWNED = SQL_GET_PERIODS.replace(" AND owner_email = :owner", "", 1)
GET_REVIEW = _variants(SQL_GET_REVIEW, _read_without_owner)
GET_PERIODS = _variants(SQL_GET_PERIODS, _read_without_owner)
# The reviewer's own review rows for the directory: no thresholds, periods or notes, so it stays a small read.
SQL_DIRECTORY_REVIEWS = f"""SELECT submissionid, status, reviewed_parameters, last_edited_date
        FROM {REVIEW} WHERE submissionid = ANY(CAST(:ids AS bigint[])) AND owner_email = :owner"""
DIRECTORY_REVIEWS = _variants(SQL_DIRECTORY_REVIEWS, _read_without_owner)


def _scope_list(v):
    """A stored parameter scope (jsonb, text or list) as a list of names, or None for every parameter."""
    if isinstance(v, str):
        v = json.loads(v)
    names = [k for k in (v or []) if isinstance(k, str)]
    return names or None


def _scope_json(v):
    return json.dumps(sorted(v)) if v else None


def _dt(v):
    return datetime.fromisoformat(v) if isinstance(v, str) else v


def _iso(v):
    return v.isoformat() if hasattr(v, "isoformat") else v


class Store:
    def __init__(self, engine):
        self.engine = engine

    # ---- reads

    def eligible_submission_ids(self):
        """Ids of submissions with at least one reading on or after MIN_DATA_DATE, largest (newest) first.

        A loose index scan on idx_tbl_wq_logger_raw_submissionid steps through the distinct ids, and for
        each one an EXISTS probe checks the date. A plain SELECT DISTINCT or GROUP BY scans the whole raw
        table. Even so it takes about 20 seconds, so the caller caches the result."""
        sql = text(f"""
            WITH RECURSIVE ids(submissionid) AS (
              (SELECT submissionid FROM {RAW} WHERE submissionid IS NOT NULL ORDER BY submissionid LIMIT 1)
              UNION ALL
              SELECT (SELECT submissionid FROM {RAW} WHERE submissionid > ids.submissionid ORDER BY submissionid LIMIT 1)
              FROM ids WHERE ids.submissionid IS NOT NULL)
            SELECT ids.submissionid FROM ids
            WHERE ids.submissionid IS NOT NULL
              AND EXISTS (SELECT 1 FROM {RAW} r WHERE r.submissionid = ids.submissionid
                          AND r.samplecollectiontimestamp >= :min_date)
            ORDER BY ids.submissionid DESC""")
        with self.engine.connect() as c:
            return [int(r[0]) for r in c.execute(sql, {"min_date": MIN_DATA_DATE})]

    def list_submissions(self, status, limit, offset, ids, reviewer=None):
        """The given submission ids (newest first, already filtered by date) with the reviewer's own review status
        and the optional tracking fields (one tracking row per id, none is fine)."""
        return self._attempt(lambda reviewed, owner, scope: self._list_submissions(status, limit, offset, ids, reviewer, owner))

    def _list_submissions(self, status, limit, offset, ids, reviewer, with_owner):
        where = ""
        params = {"ids": list(ids), "limit": limit, "offset": offset}
        join = " AND r.owner_email = :owner" if with_owner else ""
        if with_owner:
            params["owner"] = reviewer
        if status:
            where = "WHERE coalesce(r.status, 'not_reviewed') = :status"
            params["status"] = status
        sql = text(f"""
            WITH ids(submissionid) AS (SELECT unnest(CAST(:ids AS bigint[]))),
            t AS (
              SELECT DISTINCT ON (submissionid) submissionid, datatype, login_email, time_stamp,
                     login_estuary, login_siteid, login_stationno, login_sensortype, login_sensorid, original_filename
              FROM sde.submission_tracking_table
              WHERE submissionid IN (SELECT submissionid FROM ids)
              ORDER BY submissionid, time_stamp DESC NULLS LAST)
            SELECT ids.submissionid, t.datatype, t.login_email, t.time_stamp, t.login_estuary, t.login_siteid,
                   t.login_stationno, t.login_sensortype, t.login_sensorid, t.original_filename,
                   coalesce(r.status, 'not_reviewed') AS review_status, r.reviewer_email,
                   r.second_reviewer_email, count(*) OVER () AS total
            FROM ids LEFT JOIN t ON t.submissionid = ids.submissionid
                     LEFT JOIN {REVIEW} r ON r.submissionid = ids.submissionid{join}
            {where}
            ORDER BY ids.submissionid DESC
            LIMIT :limit OFFSET :offset""")
        with _guard(), self.engine.connect() as c:
            rows = [dict(r) for r in c.execute(sql, params).mappings()]
        total = rows[0]["total"] if rows else 0
        for r in rows:
            r.pop("total")
        return rows, total

    def submission_sites(self, ids):
        """{submissionid: {siteid, estuaryname, sensortype, first_ts, last_ts}} for the given ids, from the raw rows.

        siteid is the most common site of the submission (ties: the smaller id), sensortype its most common
        sensor type, first_ts and last_ts the earliest and latest reading. Reads every raw row of the ids
        through the submissionid index, so call it with one page of ids, not thousands."""
        sql = text(f"""
            WITH r AS (
              SELECT submissionid, siteid, sensortype, samplecollectiontimestamp AS ts FROM {RAW}
              WHERE submissionid = ANY(CAST(:ids AS bigint[]))),
            span AS (SELECT submissionid, min(ts) AS first_ts, max(ts) AS last_ts,
                            mode() WITHIN GROUP (ORDER BY sensortype) AS sensortype FROM r GROUP BY submissionid),
            per_site AS (SELECT submissionid, siteid, count(*) AS n FROM r WHERE siteid IS NOT NULL GROUP BY submissionid, siteid),
            top_site AS (SELECT DISTINCT ON (submissionid) submissionid, siteid FROM per_site ORDER BY submissionid, n DESC, siteid),
            names AS (SELECT siteid, min(estuaryname) AS estuaryname FROM sde.search
                      WHERE siteid IN (SELECT siteid FROM top_site) GROUP BY siteid)
            SELECT span.submissionid, top_site.siteid, names.estuaryname, span.sensortype, span.first_ts, span.last_ts
            FROM span LEFT JOIN top_site ON top_site.submissionid = span.submissionid
                      LEFT JOIN names ON names.siteid = top_site.siteid""")
        with self.engine.connect() as c:
            return {int(r["submissionid"]): dict(r) for r in c.execute(sql, {"ids": [int(i) for i in ids]}).mappings()}

    def submission_directory(self, ids):
        """{submissionid: {siteid, estuaryname, sensortype, station, first_ts, last_ts, parameters}} for the directory.

        Same site, sensor type and span rules as submission_sites, plus the most common station number and
        parameters: the raw parameter names that have at least one real reading (not null and not -88). It
        aggregates the raw rows of the ids in the database (two passes through the submissionid index) and
        returns one small row per submission, so no readings travel to the app. Call it with the ids of one
        directory, not thousands, and cache the result: raw readings of a submission do not change."""
        from .series import PARAMS
        flags = ", ".join(f"coalesce(bool_or(raw_{p} IS NOT NULL AND raw_{p} <> -88), false) AS has_{p}" for p in PARAMS)
        sql = text(f"""
            WITH span AS (
              SELECT submissionid, min(samplecollectiontimestamp) AS first_ts, max(samplecollectiontimestamp) AS last_ts,
                     mode() WITHIN GROUP (ORDER BY sensortype) AS sensortype,
                     mode() WITHIN GROUP (ORDER BY stationno) AS station, {flags}
              FROM {RAW} WHERE submissionid = ANY(CAST(:ids AS bigint[])) GROUP BY submissionid),
            per_site AS (SELECT submissionid, siteid, count(*) AS n FROM {RAW}
                         WHERE submissionid = ANY(CAST(:ids AS bigint[])) AND siteid IS NOT NULL GROUP BY submissionid, siteid),
            top_site AS (SELECT DISTINCT ON (submissionid) submissionid, siteid FROM per_site ORDER BY submissionid, n DESC, siteid),
            names AS (SELECT siteid, min(estuaryname) AS estuaryname FROM sde.search
                      WHERE siteid IN (SELECT siteid FROM top_site) GROUP BY siteid)
            SELECT span.*, top_site.siteid, names.estuaryname
            FROM span LEFT JOIN top_site ON top_site.submissionid = span.submissionid
                      LEFT JOIN names ON names.siteid = top_site.siteid""")
        out = {}
        with self.engine.connect() as c:
            for r in c.execute(sql, {"ids": [int(i) for i in ids]}).mappings():
                r = dict(r)
                r["parameters"] = [p for p in PARAMS if r.pop("has_" + p)]
                out[int(r["submissionid"])] = r
        return out

    def directory_reviews(self, ids, reviewer=None):
        """{submissionid: {status, reviewedParameters, lastEdited}} of the reviewer's own review rows for the ids.
        Submissions the reviewer never saved are absent. reviewedParameters is [] while that column is missing."""
        return self._attempt(lambda reviewed, owner, scope: self._directory_reviews(ids, reviewer, reviewed, owner, scope))

    def _directory_reviews(self, ids, reviewer, with_column, with_owner, with_scope=True):
        params = {"ids": [int(i) for i in ids]}
        if with_owner:
            params["owner"] = reviewer
        with _guard(), self.engine.connect() as c:
            rows = c.execute(text(DIRECTORY_REVIEWS[(with_column, with_owner, with_scope)]), params).mappings().all()
        out = {}
        for r in rows:
            reviewed = r["reviewed_parameters"] if with_column else None
            if isinstance(reviewed, str):
                reviewed = json.loads(reviewed)
            out[int(r["submissionid"])] = {"status": r["status"], "lastEdited": _iso(r["last_edited_date"]),
                                           "reviewedParameters": [k for k in (reviewed or []) if isinstance(k, str)]}
        return out

    def submission_exists(self, sid):
        """True when the submission has a reading on or after MIN_DATA_DATE (the same rule as the list)."""
        sql = text(f"SELECT 1 FROM {RAW} WHERE submissionid = :sid AND samplecollectiontimestamp >= :min_date LIMIT 1")
        with self.engine.connect() as c:
            return c.execute(sql, {"sid": sid, "min_date": MIN_DATA_DATE}).first() is not None

    def sensor_count(self, sid):
        """Number of distinct (siteid, stationno, sensortype, sensorid) in the submission."""
        sql = text(f"SELECT count(*) FROM (SELECT DISTINCT siteid, stationno, sensortype, sensorid FROM {RAW} "
                   "WHERE submissionid = :sid) a")
        with self.engine.connect() as c:
            return int(c.execute(sql, {"sid": sid}).scalar())

    def fetch_raw(self, sid, limit):
        """At most limit rows of the submission, all columns. Ask for row_limit + 1 to detect overflow."""
        sql = text(f"SELECT * FROM {RAW} WHERE submissionid = :sid ORDER BY samplecollectiontimestamp, objectid LIMIT :limit")
        with self.engine.connect() as c:
            return [dict(r) for r in c.execute(sql, {"sid": sid, "limit": limit}).mappings()]

    def count_unit_rows(self, sid, identity, unit_column, unit_values):
        """Read-only: raw rows of one sensor whose unit column holds one of unit_values (None matches NULL).
        unit_column must be a raw_<parameter>_unit name from the fixed parameter list; identity is
        (siteid, stationno, sensortype, sensorid)."""
        if not re.fullmatch(r"raw_[a-z_]+_unit", unit_column):
            raise ValueError("bad unit column")
        clauses, params = ["submissionid = :sid"], {"sid": sid}
        for i, (col, v) in enumerate(zip(("siteid", "stationno", "sensortype", "sensorid"), identity)):
            if v is None:
                clauses.append(f"{col} IS NULL")
            else:
                clauses.append(f"{col} = :i{i}")
                params[f"i{i}"] = v
        parts = []
        for i, v in enumerate(unit_values):
            if v is None:
                parts.append(f"{unit_column} IS NULL")
            else:
                parts.append(f"{unit_column} = :u{i}")
                params[f"u{i}"] = v
        clauses.append("(" + " OR ".join(parts) + ")")
        sql = text(f"SELECT count(*) FROM {RAW} WHERE " + " AND ".join(clauses))
        with self.engine.connect() as c:
            return int(c.execute(sql, params).scalar())

    def fetch_thresholds(self):
        """Rows of the default threshold lookup, or None when the table does not exist yet."""
        sql = text(f"SELECT * FROM {THRESHOLD} ORDER BY parameter, region")
        try:
            with _guard(), self.engine.connect() as c:
                return [dict(r) for r in c.execute(sql).mappings()]
        except ReviewTablesMissing:
            return None

    def fetch_sites(self, siteids):
        siteids = sorted({s for s in siteids if s})
        if not siteids:
            return {}
        sql = text("SELECT DISTINCT siteid, estuaryname, region, estuarytype, estuaryclass FROM sde.search "
                   "WHERE siteid IN :sites").bindparams(bindparam("sites", expanding=True))
        sites = {}
        with self.engine.connect() as c:
            for r in c.execute(sql, {"sites": siteids}).mappings():
                sites.setdefault(r["siteid"], {"estuary_name": r["estuaryname"], "region": r["region"],
                                               "estuary_type": r["estuarytype"], "estuary_class": r["estuaryclass"]})
        return sites

    def related_removals(self, sid, reviewer=None):
        """Removal periods this reviewer saved in their other submissions at the same estuary that overlap this
        submission's readings, as dicts {submissionId, sensorType, station, start, end, parameters, status, reviewer}
        (parameters is None when the removal covered every parameter)."""
        return self._attempt(lambda reviewed, owner, scope: self._related_removals(sid, reviewer, owner, scope))

    def _related_removals(self, sid, reviewer, with_owner, with_scope=True):
        fmt = lambda v: v.strftime("%Y-%m-%dT%H:%M:%S")
        params = {"sid": sid, "owner": reviewer} if with_owner else {"sid": sid}
        with _guard(), self.engine.connect() as c:
            rows = c.execute(text(RELATED_REMOVALS[(True, with_owner, with_scope)]), params).mappings().all()
        return [{"submissionId": int(r["submissionid"]), "sensorType": r["sensortype"], "station": r["stationno"],
                 "start": fmt(r["period_start"]), "end": fmt(r["period_end"]),
                 "parameters": _scope_list(r.get("parameters") if with_scope else None), "status": r["status"],
                 "reviewer": r["reviewer_email"]} for r in rows]

    def _attempt(self, run):
        """Run run(with_reviewed_parameters, with_owner, with_scope). When the database lacks reviewed_parameters,
        owner_email or the parameter scope columns yet, remember that, roll back and run again with the statements
        that do without them."""
        for _ in range(4):
            reviewed, owner, scope = _column["present"] is not False, _owner["present"] is not False, _scope["present"] is not False
            try:
                return run(reviewed, owner, scope)
            except ProgrammingError as exc:
                if reviewed and _is_missing_reviewed_column(exc):
                    _note_column_missing()
                elif owner and _is_missing_owner_column(exc):
                    _note_owner_missing()
                elif scope and _is_missing_scope_column(exc):
                    _note_scope_missing()
                else:
                    raise
        raise RuntimeError("review statements failed with every fallback")

    def get_review(self, sid, reviewer=None):
        """The reviewer's saved review as a dict, or None when they have none. reviewedParameters is None when the
        column does not exist in the database yet."""
        return self._attempt(lambda reviewed, owner, scope: self._get_review(sid, reviewer, reviewed, owner, scope))

    def _get_review(self, sid, reviewer, with_column, with_owner, with_scope=True):
        params = {"sid": sid, "owner": reviewer} if with_owner else {"sid": sid}
        with _guard(), self.engine.connect() as c:
            r = c.execute(text(GET_REVIEW[(with_column, with_owner, with_scope)]), params).mappings().first()
            if r is None:
                return None
            ps = c.execute(text(GET_PERIODS[(True, with_owner, with_scope)]), params).mappings().all()
        th = r["thresholds"]
        if isinstance(th, str):
            th = json.loads(th)
        reviewed = None
        if with_column:
            reviewed = r["reviewed_parameters"]
            if isinstance(reviewed, str):
                reviewed = json.loads(reviewed)
            reviewed = [k for k in (reviewed or []) if isinstance(k, str)]
        fmt = lambda v: v.strftime("%Y-%m-%dT%H:%M:%S")

        def period(p):
            out = {"start": fmt(p["period_start"]), "end": fmt(p["period_end"])}
            if with_scope:
                if _scope_list(p.get("parameters")):
                    out["parameters"] = _scope_list(p.get("parameters"))
                if (p.get("note") or "").strip():
                    out["note"] = p["note"]
            return out
        return {"status": r["status"], "notes": r["notes"] or "", "removeFails": bool(r["remove_fails"]),
                "removeFailsParameters": _scope_list(r.get("remove_fails_parameters")) if with_scope else None,
                "thresholds": th, "reviewedParameters": reviewed,
                "removedPeriods": [period(p) for p in ps if p["period_type"] == "remove"],
                "keptPeriods": [period(p) for p in ps if p["period_type"] == "good"],
                "reviewerEmail": r["reviewer_email"], "reviewedDate": _iso(r["reviewed_date"]),
                "secondReviewerEmail": r["second_reviewer_email"], "secondReviewedDate": _iso(r["second_reviewed_date"]),
                "finalizedDate": _iso(r["finalized_date"]), "updatedDate": _iso(r["last_edited_date"])}

    # ---- unit review reads

    def series_means(self):
        """Mean of every sensor series in the raw table. Scans the whole raw table (about 3 minutes)."""
        from .unit_review import series_means_sql
        with self.engine.connect() as c:
            return [dict(r) for r in c.execute(text(series_means_sql(RAW))).mappings()]

    def unit_options(self):
        """{parameter: [allowed units]} from the checker's unit lookup tables, without Not Recorded."""
        from .unit_review import FIXED_UNITS, LOOKUPS
        out = {p: [u] for p, u in FIXED_UNITS.items()}
        with self.engine.connect() as c:
            for p, table in LOOKUPS.items():
                units = [r[0] for r in c.execute(text(f"SELECT unit FROM sde.{table} ORDER BY objectid"))]
                out[p] = [u for u in units if u and u.strip().lower() != "not recorded"]
        return out

    def list_unit_reviews(self):
        """Every series that is flagged now or already has a correct unit, by submission (newest first)."""
        sql = text(f"""SELECT objectid, submissionid, siteid, stationno, sensortype, sensorid, parameter, recorded_unit,
                              n_values, series_mean, usual_mean, ratio, flagged, last_checked_date,
                              correct_unit, reviewer_email, reviewed_date
                         FROM {UNIT} WHERE flagged OR correct_unit IS NOT NULL
                        ORDER BY submissionid DESC, siteid, stationno, sensorid, parameter, recorded_unit""")
        with _guard(), self.engine.connect() as c:
            rows = [dict(r) for r in c.execute(sql).mappings()]
        for r in rows:
            for k in ("last_checked_date", "reviewed_date"):
                r[k] = _iso(r[k])
        return rows

    def get_unit_review(self, objectid):
        sql = text(f"SELECT objectid, parameter, submissionid FROM {UNIT} WHERE objectid = :objectid")
        with _guard(), self.engine.connect() as c:
            r = c.execute(sql, {"objectid": objectid}).mappings().first()
        return dict(r) if r else None

    # ---- unit review writes

    def save_unit_flags(self, flagged, checked_at, user):
        """Upsert the flagged series and clear the flag on series no longer flagged, in one transaction."""
        rows = [{"key": f["key"], "submissionid": f["submissionid"], "siteid": f.get("siteid"),
                 "stationno": f.get("stationno"), "sensortype": f.get("sensortype"), "sensorid": f.get("sensorid"),
                 "parameter": f["parameter"], "unit": f["unit"], "n": int(f["n"]), "mean": f["mean"],
                 "usual_mean": f["usual_mean"], "ratio": f["ratio"], "checked_at": checked_at, "user": user}
                for f in flagged]
        with _guard(), self.engine.begin() as c:
            for i in range(0, len(rows), CHUNK):
                c.execute(text(SQL_UPSERT_UNIT_FLAG), rows[i:i + CHUNK])
            c.execute(text(SQL_UNFLAG_UNIT), {"checked_at": checked_at})

    def save_unit(self, objectid, correct_unit, user):
        """Record (or clear, with None) the correct unit of one series."""
        with _guard(), self.engine.begin() as c:
            c.execute(text(SQL_SAVE_UNIT), {"objectid": objectid, "correct_unit": correct_unit,
                                            "reviewer_email": user if correct_unit else None,
                                            "reviewed_date": now() if correct_unit else None, "user": user})

    def save_units(self, updates, user):
        """Record the correct unit of several series, [(objectid, unit)], in one transaction."""
        rows = [{"objectid": oid, "correct_unit": unit, "reviewer_email": user if unit else None,
                 "reviewed_date": now() if unit else None, "user": user} for oid, unit in updates]
        if not rows:
            return
        with _guard(), self.engine.begin() as c:
            c.execute(text(SQL_SAVE_UNIT), rows)

    # ---- writes

    def _write_review(self, c, sid, review, user, fields, with_column=True, with_owner=True, with_scope=True):
        params = {
            "sid": sid, "owner": user, "status": fields["status"], "notes": review["notes"], "remove_fails": review["removeFails"],
            "remove_fails_parameters": _scope_json(review.get("removeFailsParameters")),
            "thresholds": None if review["thresholds"] is None else json.dumps(review["thresholds"]),
            "reviewed_parameters": json.dumps(review.get("reviewedParameters") or []),
            "reviewer_email": fields.get("reviewer_email"), "reviewed_date": _dt(fields.get("reviewed_date")),
            "second_reviewer_email": fields.get("second_reviewer_email"),
            "second_reviewed_date": _dt(fields.get("second_reviewed_date")),
            "finalized_date": _dt(fields.get("finalized_date")), "user": user}
        if not with_column:
            del params["reviewed_parameters"]
        if not with_owner:
            del params["owner"]
        if not with_scope:
            del params["remove_fails_parameters"]
        c.execute(text(UPSERT_REVIEW[(with_column, with_owner, with_scope)]), params)
        c.execute(text(SQL_DELETE_PERIODS if with_owner else SQL_DELETE_PERIODS_UNOWNED),
                  {"sid": sid, "owner": user} if with_owner else {"sid": sid})
        rows = [{"sid": sid, "owner": user, "period_type": t, "period_start": _dt(p["start"]), "period_end": _dt(p["end"]),
                 "parameters": _scope_json(p.get("parameters")), "note": p["note"] if (p.get("note") or "").strip() else None,
                 "user": user}
                for t, key in (("remove", "removedPeriods"), ("good", "keptPeriods")) for p in review[key]]
        for r in rows:
            if not with_owner:
                del r["owner"]
            if not with_scope:
                del r["parameters"], r["note"]
        if rows:
            c.execute(text(INSERT_PERIOD[(True, with_owner, with_scope)]), rows)

    def save_draft(self, sid, review, user):
        """Status draft, reviewer fields cleared, and the reviewer's rows for the submission removed from final, in one transaction."""
        def write(with_column, with_owner, with_scope):
            with _guard(), self.engine.begin() as c:
                self._write_review(c, sid, review, user, {"status": "draft"}, with_column, with_owner, with_scope)
                self._delete_final(c, sid, user, with_owner)
        self._attempt(write)

    def _delete_final(self, c, sid, user, with_owner):
        c.execute(text(SQL_DELETE_FINAL if with_owner else SQL_DELETE_FINAL_UNOWNED),
                  {"sid": sid, "owner": user} if with_owner else {"sid": sid})

    def save_decision(self, sid, review, user, fields, final_rows=None):
        """Save the decision. final_rows (finalized only) replace the reviewer's rows for the submission in final, in the same transaction."""
        self._attempt(lambda with_column, with_owner, with_scope:
                      self._save_decision(sid, review, user, fields, final_rows, with_column, with_owner, with_scope))

    def _save_decision(self, sid, review, user, fields, final_rows, with_column, with_owner, with_scope=True):
        with _guard(), self.engine.begin() as c:
            self._write_review(c, sid, review, user, fields, with_column, with_owner, with_scope)
            self._delete_final(c, sid, user, with_owner)
            if final_rows:
                if with_owner:
                    final_rows = [{**r, "owner_email": user} for r in final_rows]
                columns = list(final_rows[0].keys())
                sql = text(final_insert_sql(columns))
                at = fields["finalized_date"]
                for i in range(0, len(final_rows), CHUNK):
                    c.execute(sql, [{**{f"c_{k}": v for k, v in r.items()}, "finalized_at": at}
                                    for r in final_rows[i:i + CHUNK]])


def now():
    return datetime.now(timezone.utc)
