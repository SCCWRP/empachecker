"""EMPA logger expert review tool at /logger-review.

A reviewer opens a logger submission, checks the automatic QC flags, edits thresholds, removes or
marks periods, and finalizes, asks for another QA, or rejects. Sign-in is an allowlisted email plus
a shared password whose PBKDF2 hash is LOGGER_REVIEW_PASSWORD_HASH in proj/config/config.json. Every review, period and final row belongs to the signed-in reviewer (owner_email) and
every read is limited to it, so reviewers never see each other's work. Review writes touch only sde.tbl_wq_logger_review, sde.tbl_wq_logger_review_period
and sde.tbl_wq_logger_final, with the _test suffix during the testing phase (store.TEST_SUFFIX). Raw data is never edited.

The page's unit question lets a reviewer request another unit for a series; the choice is only
recorded in the draft's thresholds and changes no threshold, flag or removal (the raw table and the
unit review table are not written by the review). Finalizing the parameter emails the data manager an UPDATE script for the raw table (see
unit_change_request and logger_review_lib/unit_change.py). logger_review_lib/unit_review.py flags
series whose mean is 10x or more away from the usual mean for the same parameter and unit.
"""
import hashlib
import hmac
import json
import os
import re
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

from flask import Blueprint, current_app, g, jsonify, redirect, render_template, request, session, url_for

from .logger_review_lib import removal, unit_change, unit_review, validation
from .logger_review_lib import series as sr
from .logger_review_lib import store as store_tables
from .logger_review_lib.store import ReviewTablesMissing, Store, reviewed_column_missing, scope_columns_missing
from .logger_review_lib.validation import ValidationError
from .utils.mail import send_mail

logger_review = Blueprint("logger_review", __name__)

# Only these reviewers may sign in. Compared lowercased and trimmed. The live list is
# LOGGER_REVIEW_ALLOWED_EMAILS in the untracked proj/config/config.json, so outside reviewers'
# addresses stay out of this public repo; this tuple is only the fallback when that key is unset.
ALLOWED_EMAILS = ("duyn@sccwrp.org", "janw@sccwrp.org")

MAX_TRIES = 5                 # wrong passwords per email before a lockout
LOCK_SECONDS = 15 * 60        # how long that lockout lasts
SESSION_SECONDS = 12 * 60 * 60
DEFAULT_ROW_LIMIT = 100000
MAX_PAGE = 1000
# Only these submissions are open in the tool, for Jan and Nicholas's side by side test review
# (Jan, 2026-11-24: "maybe we could add 5 submissions for us to review"). Single sensor, not yet
# reviewed, North and South, CTD, minidot, EXO and troll. App config LOGGER_REVIEW_SUBMISSION_IDS
# overrides this; None there opens every eligible submission again.
REVIEW_SUBMISSION_IDS = (1786295104, 1791239881, 1787681209, 1794869184, 1794869080)
MULTI_SENSOR_MESSAGE = "This submission has more than one sensor and cannot be finalized here yet."
STATUS_LABEL = {"not_reviewed": "Not reviewed", "draft": "Draft", "needs_another_qa": "Needs another QA",
                "finalized": "Finalized", "rejected": "Rejected"}
EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# Wrong-password counts live in this process (the app runs as one uwsgi process), not the cookie.
_lock = threading.Lock()
_failures = {}     # email -> {"count", "until"}
LIST_CACHE_SECONDS = 5 * 60
_ids_lock = threading.Lock()
_ids_cache = {"at": 0.0, "ids": []}   # submission ids in the review list, newest first (per worker process)


class ApiError(Exception):
    def __init__(self, status, code, message):
        self.status, self.code, self.message = status, code, message


@logger_review.errorhandler(ApiError)
def api_error(e):
    return jsonify({"error": {"code": e.code, "message": e.message}}), e.status


@logger_review.errorhandler(ValidationError)
def validation_error(e):
    return jsonify({"error": {"code": "invalid_input", "message": str(e)}}), 400


@logger_review.errorhandler(ReviewTablesMissing)
def tables_missing(_):
    return jsonify({"error": {"code": "review_tables_missing",
                              "message": "The review tables do not exist in the database yet."}}), 503


@logger_review.teardown_request
def release_engine(_exc):
    eng = g.get("eng")
    try:
        if eng is not None:
            eng.dispose()
    except Exception:
        pass


# ---- sign-in

def clean_email(value):
    return value.strip().lower() if isinstance(value, str) else ""


def password_ok(password):
    """Check against "pbkdf2_sha256$<iterations>$<salt hex>$<hash hex>" from config.json."""
    stored = current_app.config.get("LOGGER_REVIEW_PASSWORD_HASH")
    if not isinstance(stored, str) or stored.count("$") != 3:
        raise ApiError(503, "password_not_configured", "Password sign-in is not set up on this server.")
    algo, iterations, salt, digest = stored.split("$")
    if algo != "pbkdf2_sha256":
        raise ApiError(503, "password_not_configured", "Password sign-in is not set up on this server.")
    got = hashlib.pbkdf2_hmac("sha256", password.encode(), bytes.fromhex(salt), int(iterations)).hex()
    return hmac.compare_digest(got, digest)


def allowed_emails():
    """Reviewers who may sign in: LOGGER_REVIEW_ALLOWED_EMAILS from config.json, else ALLOWED_EMAILS."""
    configured = current_app.config.get("LOGGER_REVIEW_ALLOWED_EMAILS")
    if isinstance(configured, (list, tuple)):
        emails = tuple(clean_email(e) for e in configured if isinstance(e, str) and e.strip())
        if emails:
            return emails
    return ALLOWED_EMAILS


def json_body():
    body = request.get_json(silent=True)
    return body if isinstance(body, dict) else {}


def current_reviewer():
    """The signed-in reviewer email, or None. Sessions end after 12 hours."""
    email = session.get("logger_review_email")
    signed = session.get("logger_review_signed_at")
    if not email or not isinstance(signed, (int, float)) or time.time() - signed > SESSION_SECONDS \
            or email not in allowed_emails():
        for k in ("logger_review_email", "logger_review_signed_at"):
            session.pop(k, None)
        return None
    return email


@logger_review.post("/logger-review/api/sign-in")
def sign_in():
    body = json_body()
    email = clean_email(body.get("email"))
    password = body.get("password") if isinstance(body.get("password"), str) else ""
    if not EMAIL.match(email):
        raise ApiError(400, "invalid_email", "Enter a valid email address.")
    if email not in allowed_emails():
        raise ApiError(403, "email_not_authorized", "This email is not authorized to use logger review.")
    now = time.time()
    with _lock:
        state = _failures.get(email)
        if state and state["until"] > now:
            raise ApiError(429, "locked", "Too many wrong passwords. Try again in 15 minutes.")
    ok = password_ok(password)
    with _lock:
        if not ok:
            state = _failures.get(email)
            if not state or state["until"]:
                state = _failures[email] = {"count": 0, "until": 0}
            state["count"] += 1
            if state["count"] >= MAX_TRIES:
                state["until"] = now + LOCK_SECONDS
        else:
            _failures.pop(email, None)
    if not ok:
        raise ApiError(401, "invalid_password", "That password is not correct.")
    session["logger_review_email"] = email
    session["logger_review_signed_at"] = time.time()
    warm_list_cache(current_app._get_current_object())
    return jsonify({"email": email})


@logger_review.post("/logger-review/api/logout")
def logout():
    for k in ("logger_review_email", "logger_review_signed_at"):
        session.pop(k, None)
    return jsonify({"ok": True})


# ---- pages

def page_base():
    return request.script_root + "/logger-review"


def js_string(value):
    return json.dumps(value).replace("<", "\\u003c")


@logger_review.get("/logger-review")
def review_page():
    email = current_reviewer()
    if not email:
        return render_template("logger_review_signin.html", base=page_base())
    html = render_template("logger_review.html", static_base=url_for("static", filename="logger_review/")[:-1])
    html = html.replace('var LR_BASE = "";', "var LR_BASE = " + js_string(request.script_root) + ";", 1)
    html = html.replace('var LR_EMAIL = "";', "var LR_EMAIL = " + js_string(email) + ";", 1)
    resp = current_app.response_class(html, mimetype="text/html")
    resp.headers["Cache-Control"] = "no-store"
    return resp


# ---- review API

def store():
    cached = current_app.config.get("LOGGER_REVIEW_STORE")
    return cached if cached is not None else Store(g.eng)


def default_thresholds():
    """Default thresholds from sde.lu_wq_logger_qc_threshold, or the bundled JSON while the table is missing."""
    rows = store().fetch_thresholds()
    if rows is None:
        current_app.logger.warning("sde.lu_wq_logger_qc_threshold missing; using thresholds_main.json")
    return sr.load_defaults(rows)


def reviewer_or_401():
    email = current_reviewer()
    if not email:
        raise ApiError(401, "sign_in_required", "Sign in to use the logger review.")
    return email


def row_limit():
    return current_app.config.get("LOGGER_REVIEW_ROW_LIMIT") or int(os.environ.get("MAX_SUBMISSION_ROWS", DEFAULT_ROW_LIMIT))


def empty_review():
    return {"exists": False, "status": "draft", "notes": "", "removeFails": False, "removeFailsParameters": None, "removedPeriods": [],
            "keptPeriods": [], "reviewedParameters": [], "thresholds": None, "reviewerEmail": None, "reviewedDate": None,
            "secondReviewerEmail": None, "secondReviewedDate": None, "finalizedDate": None, "updatedDate": None,
            "decidedAt": None}


def review_json(saved):
    if saved is None:
        return {**empty_review(), "periodScopeSupported": not scope_columns_missing()}
    r = {**saved, "exists": True, "reviewedParameters": saved.get("reviewedParameters") or []}
    r["periodScopeSupported"] = not scope_columns_missing()
    r["decidedAt"] = None if saved["status"] == "draft" else (saved["secondReviewedDate"] or saved["reviewedDate"])
    return r


REVIEW_FIELDS = ("notes", "removeFails", "removeFailsParameters", "removedPeriods", "keptPeriods", "thresholds", "reviewedParameters")


def review_from_saved(saved):
    """A draft body (the shape validation.review_body returns) from a saved review, or an empty one."""
    if saved:
        return {k: saved.get(k) for k in REVIEW_FIELDS}
    return {"notes": "", "removeFails": False, "removeFailsParameters": None, "removedPeriods": [], "keptPeriods": [],
            "thresholds": None, "reviewedParameters": []}


def eligible_ids(st=None, force=False):
    """The review list ids, cached for 5 minutes because finding them in the raw table takes about 20 seconds."""
    with _ids_lock:
        if force or time.time() - _ids_cache["at"] > LIST_CACHE_SECONDS:
            _ids_cache["ids"] = (st or store()).eligible_submission_ids()
            _ids_cache["at"] = time.time()
        return _ids_cache["ids"]


def warm_list_cache(app):
    """Fill the list cache in the background right after sign-in so the page does not wait for it."""
    if app.config.get("LOGGER_REVIEW_STORE") is not None or time.time() - _ids_cache["at"] <= LIST_CACHE_SECONDS:
        return

    def run():
        try:
            from sqlalchemy import create_engine
            eng = create_engine(os.environ["DB_CONNECTION_STRING"], pool_pre_ping=True)
            try:
                eligible_ids(Store(eng))
            finally:
                eng.dispose()
        except Exception as exc:
            app.logger.error("Logger review list warm-up failed: %s", type(exc).__name__)
    threading.Thread(target=run, daemon=True).start()


def review_ids():
    """The submission ids open for review, or None when every eligible submission is open."""
    ids = current_app.config.get("LOGGER_REVIEW_SUBMISSION_IDS", REVIEW_SUBMISSION_IDS)
    return None if ids is None else {int(i) for i in ids}


def is_open(sid):
    ids = review_ids()
    return ids is None or int(sid) in ids


def require_submission(sid):
    if not is_open(sid) or not store().submission_exists(sid):
        raise ApiError(404, "not_found", f"Submission {sid} was not found.")


def load_rows(sid):
    """All raw rows of a submission, or an ApiError when it is empty or above the row limit."""
    limit = row_limit()
    rows = store().fetch_raw(sid, limit + 1)
    if not rows:
        raise ApiError(404, "no_rows", f"Submission {sid} has no logger rows.")
    if len(rows) > limit:
        raise ApiError(413, "too_many_rows",
                       f"Submission {sid} has more than {limit} rows, which is too large to review in the page yet.")
    return rows


def require_all_reviewed(rows, reviewed, sites):
    """409 unless every series of the submission is in the saved reviewed set. reviewed is None while the
    reviewed_parameters column is missing in the database, and then the rule is not enforced here."""
    if reviewed is None:
        current_app.logger.warning("reviewed_parameters column missing; not enforcing the all-parameters-reviewed rule")
        return
    try:
        norm = sr.normalize_rows(rows)
        norm.sort(key=lambda r: (r["samplecollectiontimestamp"], r["objectid"]))   # same order as build_submission
        series = sr.build_series(norm, default_thresholds(), sites)
    except sr.DataError as e:
        raise ApiError(422, "bad_data", str(e)) from None
    done = set(reviewed)
    missing = [s for s in series if s.key not in done]
    if not missing:
        return
    counts = {}
    for s in series:
        counts[s.parameter] = counts.get(s.parameter, 0) + 1
    names = [sr.TITLES.get(s.parameter, s.parameter) + (f" ({s.unit})" if counts[s.parameter] > 1 else "") for s in missing]
    raise ApiError(409, "parameters_not_reviewed", "Review every parameter before finalizing: " + ", ".join(names) + ".")


def reading_years(first, last):
    """Calendar years from the first to the last reading, e.g. Dec 2025 to Apr 2026 gives [2025, 2026]."""
    if first is None or last is None:
        return []
    year = lambda v: v.year if hasattr(v, "year") else int(str(v)[:4])
    return list(range(year(first), year(last) + 1))


@logger_review.get("/logger-review/api/submissions")
def list_submissions():
    user = reviewer_or_401()
    status = request.args.get("status") or None
    if status is not None and status not in validation.LIST_STATUSES:
        raise ValidationError("status must be one of " + ", ".join(validation.LIST_STATUSES))
    try:
        limit = int(request.args.get("limit", MAX_PAGE))
        offset = int(request.args.get("offset", 0))
    except ValueError:
        raise ValidationError("limit and offset must be integers") from None
    if not 1 <= limit <= MAX_PAGE or offset < 0:
        raise ValidationError(f"limit must be 1 to {MAX_PAGE} and offset 0 or more")
    ids = review_ids()
    ids = eligible_ids() if ids is None else sorted(ids, reverse=True)
    rows, total = store().list_submissions(status, limit, offset, ids, user)
    spans = store().submission_sites([r["submissionid"] for r in rows]) if rows else {}
    items = []
    for r in rows:
        sp = spans.get(r["submissionid"]) or {}
        items.append({"submissionId": str(r["submissionid"]), "datatype": r.get("datatype"),
                      "submittedBy": r.get("login_email"), "submittedAt": r.get("time_stamp"),
                      "estuary": r.get("login_estuary"), "siteId": sp.get("siteid") or r.get("login_siteid"),
                      "estuaryName": sp.get("estuaryname"), "years": reading_years(sp.get("first_ts"), sp.get("last_ts")),
                      "station": r.get("login_stationno"), "sensorType": sp.get("sensortype") or r.get("login_sensortype"),
                      "sensorId": r.get("login_sensorid"), "fileName": r.get("original_filename"),
                      "status": r["review_status"], "statusLabel": STATUS_LABEL[r["review_status"]],
                      "reviewerEmail": r.get("reviewer_email"), "secondReviewerEmail": r.get("second_reviewer_email")})
    return jsonify({"items": items, "total": total, "limit": limit, "offset": offset})


# What the directory table shows for every status. needs_another_qa has no tile of its own: the reviewer already
# decided, but another QA is pending and the reviewer can still reopen it, so it is "In progress" in the directory.
DIRECTORY_STATUS = {"not_reviewed": "not_started", "draft": "in_progress", "needs_another_qa": "in_progress",
                    "finalized": "finalized", "rejected": "rejected"}
DIRECTORY_LABEL = {"not_started": "Not started", "in_progress": "In progress", "finalized": "Finalized", "rejected": "Rejected"}
DIRECTORY_CACHE_SECONDS = 5 * 60
_dir_lock = threading.Lock()
_dir_cache = {}   # submission id -> (cached at, info from Store.submission_directory); raw readings of a submission do not change


def series_parameter(key):
    """The parameter of a series key "siteid|stationno|sensortype|sensorid|parameter|unit"."""
    parts = str(key).split("|")
    return parts[-2] if len(parts) >= 2 else None


def directory_info(st, ids):
    """Submission info for the directory, from a per process cache, reading the database only for ids not cached."""
    now_ = time.time()
    with _dir_lock:
        fresh = {i: v[1] for i, v in _dir_cache.items() if i in ids and now_ - v[0] <= DIRECTORY_CACHE_SECONDS}
    missing = [i for i in ids if i not in fresh]
    if missing:
        got = st.submission_directory(missing)
        with _dir_lock:
            for i, info in got.items():
                _dir_cache[i] = (now_, info)
        fresh.update(got)
    return fresh


@logger_review.get("/logger-review/api/my-submissions")
def my_submissions():
    """Everything the directory table needs for the signed-in reviewer, in two database reads: the submissions'
    site, station, sensor, years and parameters (aggregated in the database, cached), and the reviewer's own review rows."""
    user = reviewer_or_401()
    ids = review_ids()
    ids = eligible_ids() if ids is None else sorted(ids, reverse=True)
    st = store()
    info = directory_info(st, ids) if ids else {}
    reviews = st.directory_reviews(ids, user) if ids else {}
    items = []
    for sid in ids:
        sp = info.get(sid)
        if sp is None:
            continue   # no raw rows
        rv = reviews.get(sid)
        status = DIRECTORY_STATUS.get(rv["status"], "in_progress") if rv else "not_started"
        done = {series_parameter(k) for k in (rv or {}).get("reviewedParameters", [])}
        years = reading_years(sp.get("first_ts"), sp.get("last_ts"))
        for order, p in enumerate(sp["parameters"]):
            # One row per submission and parameter. The status is this reviewer's own for that parameter.
            if status == "rejected":
                row_status = "rejected"
            elif status == "finalized" or p in done:
                row_status = "finalized"
            elif rv:
                row_status = "in_progress"
            else:
                row_status = "not_started"
            items.append({"submissionId": str(sid), "parameter": p, "parameterLabel": sr.TITLES.get(p, p),
                          "parameterOrder": order, "estuaryName": sp.get("estuaryname"), "siteId": sp.get("siteid"),
                          "station": sp.get("station"), "sensorType": sp.get("sensortype"), "years": years,
                          "status": row_status, "statusLabel": DIRECTORY_LABEL[row_status],
                          "submissionStatus": status, "decision": rv["status"] if rv else None,
                          "lastEdited": rv["lastEdited"] if rv else None})
    return jsonify({"items": items, "total": len(items)})


def allowed_units():
    """{parameter: [allowed units]} for the unit selector. Empty when the lookup tables cannot be read,
    and then the selector offers only the recorded unit."""
    try:
        return store().unit_options()
    except Exception:
        current_app.logger.warning("unit lookup tables could not be read; unit selector shows recorded units only")
        return {}


@logger_review.get("/logger-review/api/submissions/<sid>")
def get_submission(sid):
    user = reviewer_or_401()
    sid = validation.submission_id(sid)
    require_submission(sid)
    rows = load_rows(sid)
    sites = store().fetch_sites([r.get("siteid") for r in rows])
    try:
        data = sr.build_submission(sid, rows, sites, default_thresholds(), unit_options=allowed_units())
    except sr.DataError as e:
        raise ApiError(422, "bad_data", str(e)) from None
    return jsonify({"submission": data, "review": review_json(store().get_review(sid, user))})


@logger_review.get("/logger-review/api/submissions/<sid>/related-removals")
def get_related_removals(sid):
    """Removal periods the signed-in reviewer saved in their other submissions at the same estuary that overlap
    this submission's readings. Other reviewers' removals are never shown."""
    user = reviewer_or_401()
    sid = validation.submission_id(sid)
    require_submission(sid)
    return jsonify({"items": store().related_removals(sid, user)})


@logger_review.put("/logger-review/api/submissions/<sid>/review")
def put_review(sid):
    user = reviewer_or_401()
    sid = validation.submission_id(sid)
    review = validation.review_body(request.get_json(silent=True))
    require_submission(sid)
    store().save_draft(sid, review, user)
    return jsonify({"review": review_json(store().get_review(sid, user))})


UNIT_EMAIL_DEFAULT = "duyn@sccwrp.org"


def send_unit_change_email(to, subject, body):
    """The only place the review sends mail, so the local preview and the tests can replace it."""
    send_mail(current_app.mail_from, [to], subject, body, server=current_app.config["MAIL_SERVER"])


@logger_review.post("/logger-review/api/submissions/<sid>/unit-change")
def unit_change_request(sid):
    """Email the data manager a SQL script that sets the recorded unit of one series in the raw table.
    Nothing is written to the raw table. A request is sent once per series and unit."""
    user = reviewer_or_401()
    sid = validation.submission_id(sid)
    body = json_body()
    key, unit = body.get("seriesKey"), body.get("unit")
    if not isinstance(key, str) or not key or len(key) > validation.MAX_KEY or not isinstance(unit, str) \
            or not unit.strip() or len(unit.strip()) > validation.MAX_UNIT:
        raise ValidationError("seriesKey and unit are required")
    unit = unit.strip()
    require_submission(sid)
    raw = load_rows(sid)
    sites = store().fetch_sites([r.get("siteid") for r in raw])
    try:
        norm = sr.normalize_rows(raw)
        norm.sort(key=lambda r: (r["samplecollectiontimestamp"], r["objectid"]))
        found = next((s for s in sr.build_series(norm, default_thresholds(), sites) if s.key == key), None)
    except sr.DataError as e:
        raise ApiError(422, "bad_data", str(e)) from None
    if found is None:
        raise ValidationError("seriesKey is not a series of this submission")
    if unit == found.unit:
        raise ValidationError("The unit is the recorded unit; there is nothing to change")
    if unit not in allowed_units().get(found.parameter, []):
        raise ValidationError(f"{unit} is not an allowed unit for raw_{found.parameter}")
    column = unit_change.unit_column(found.parameter)
    if column not in found.rows[0]:
        raise ValidationError(f"raw_{found.parameter} has no unit column")
    saved = store().get_review(sid, user)
    thresholds = (saved or {}).get("thresholds") or {}
    if (thresholds.get(key) or {}).get("unit_request_sent") == unit:
        return jsonify({"sent": False, "already": True})
    identity = tuple(found.identity)
    old_values = {r.get(column) for r in found.rows}
    count = store().count_unit_rows(sid, identity, column, old_values)
    if count == 0:
        raise ApiError(409, "no_matching_rows", "No raw rows match this series, so there is nothing to update.")
    stamp = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")
    sql = unit_change.build_sql(sid, identity, found.parameter, old_values, unit, count, user, stamp)
    link = request.host_url.rstrip("/") + page_base()
    subject, text_body = unit_change.build_email(sid, identity, found.parameter, old_values, unit, count, user, stamp, link, sql)
    try:
        send_unit_change_email(current_app.config.get("LOGGER_REVIEW_UNIT_EMAIL") or UNIT_EMAIL_DEFAULT, subject, text_body)
    except Exception:
        current_app.logger.error("Unit change email for submission %s could not be sent", sid, exc_info=True)
        raise ApiError(502, "email_failed", "The unit change request could not be emailed. Try again.") from None
    try:   # remember the request in the draft so it is not sent twice
        review = review_from_saved(saved)
        thresholds[key] = {**(thresholds.get(key) or {}), "unit_request_sent": unit}
        review["thresholds"] = thresholds
        store().save_draft(sid, review, user)
    except Exception:
        current_app.logger.error("Unit change request for submission %s was sent but not recorded in the draft", sid, exc_info=True)
    return jsonify({"sent": True, "rows": count})


@logger_review.post("/logger-review/api/submissions/<sid>/decision")
def post_decision(sid):
    user = reviewer_or_401()
    sid = validation.submission_id(sid)
    decision, reject_note = validation.decision_body(request.get_json(silent=True))
    require_submission(sid)
    if store().sensor_count(sid) > 1:
        raise ApiError(409, "multiple_sensors", MULTI_SENSOR_MESSAGE)
    saved = store().get_review(sid, user)
    review = review_from_saved(saved)
    reviewed = saved.get("reviewedParameters") if saved else []
    review["reviewedParameters"] = reviewed or []
    if reviewed_column_missing():
        reviewed = None   # column not deployed yet: the rule cannot be enforced on the server
    now = datetime.now(timezone.utc)
    final_rows = None
    if decision == "rejected":
        # The whole submission is set aside: the status is rejected and the reviewer's final rows are deleted, so none of
        # its readings reach the final table. The reason is added to the notes, and any later edit or Undo rejection
        # returns the submission to draft.
        if reject_note:
            review["notes"] = (review["notes"].rstrip() + "\n\n" if review["notes"].strip() else "") + "Rejected: " + reject_note
        if not review["notes"].strip():
            raise ApiError(400, "note_required", "Add a note before rejecting.")
        fields = {"status": "rejected", "reviewer_email": user, "reviewed_date": now}
    elif decision == "needs_another_qa":
        raw = load_rows(sid)
        require_all_reviewed(raw, reviewed, store().fetch_sites([r.get("siteid") for r in raw]))
        fields = {"status": "needs_another_qa", "reviewer_email": user, "reviewed_date": now}
    else:
        if saved and saved["status"] == "needs_another_qa":
            first = saved["reviewerEmail"] or ""
            if first.strip().lower() == user.lower():
                raise ApiError(409, "same_reviewer", "A different reviewer must finalize a submission that needs another QA.")
            fields = {"status": "finalized", "reviewer_email": saved["reviewerEmail"], "reviewed_date": saved["reviewedDate"],
                      "second_reviewer_email": user, "second_reviewed_date": now, "finalized_date": now}
        else:
            fields = {"status": "finalized", "reviewer_email": user, "reviewed_date": now, "finalized_date": now}
        raw = load_rows(sid)
        require_all_reviewed(raw, reviewed, store().fetch_sites([r.get("siteid") for r in raw]))
        try:
            cfg = default_thresholds()
            sites = store().fetch_sites([r.get("siteid") for r in raw])
            gone = removal.removed_readings(raw, review["thresholds"], review["removeFails"],
                                            review["removedPeriods"], review["keptPeriods"], cfg, sites,
                                            review.get("removeFailsParameters"))
            review["thresholds"] = removal.resolved_thresholds(raw, review["thresholds"], cfg, sites)
        except sr.DataError as e:
            raise ApiError(422, "bad_data", str(e)) from None
        final_rows = removal.build_final_rows(raw, gone)
    store().save_decision(sid, review, user, fields, final_rows)
    return jsonify({"review": review_json(store().get_review(sid, user)),
                    "finalRows": len(final_rows) if final_rows is not None else 0})


# ---- unit review API

_unit_lock = threading.Lock()
_unit_refresh = {"running": False, "startedAt": None, "finishedAt": None, "error": None, "flagged": None}


def refresh_units(st, user):
    """Rerun the unit check over the whole raw table and save the flagged series. About 3 minutes."""
    checked_at = datetime.now(timezone.utc)
    flagged = unit_review.flag_series(st.series_means())
    st.save_unit_flags(flagged, checked_at, user)
    return len(flagged)


def start_unit_refresh(app, user):
    with _unit_lock:
        if _unit_refresh["running"]:
            return False
        _unit_refresh.update(running=True, startedAt=datetime.now(timezone.utc).isoformat(), error=None)

    def run():
        n, error = None, None
        try:
            test_store = app.config.get("LOGGER_REVIEW_STORE")
            if test_store is not None:
                n = refresh_units(test_store, user)
            else:
                from sqlalchemy import create_engine
                eng = create_engine(os.environ["DB_CONNECTION_STRING"], pool_pre_ping=True)
                try:
                    n = refresh_units(Store(eng), user)
                finally:
                    eng.dispose()
        except ReviewTablesMissing:
            error = "The unit review table does not exist in the database yet."
        except Exception as exc:
            app.logger.error("Logger unit review refresh failed: %s", type(exc).__name__)
            error = "The refresh failed. Try again later."
        with _unit_lock:
            _unit_refresh.update(running=False, finishedAt=datetime.now(timezone.utc).isoformat(), error=error, flagged=n)

    if app.config.get("LOGGER_REVIEW_STORE") is not None and app.config.get("LOGGER_REVIEW_SYNC_REFRESH"):
        run()
    else:
        threading.Thread(target=run, daemon=True).start()
    return True


def unit_json(r):
    return {"id": r["objectid"], "submissionId": str(r["submissionid"]), "siteId": r.get("siteid"),
            "station": r.get("stationno"), "sensorType": r.get("sensortype"), "sensorId": r.get("sensorid"),
            "parameter": r["parameter"], "label": sr.TITLES.get(r["parameter"], r["parameter"]),
            "recordedUnit": r["recorded_unit"], "values": r.get("n_values"),
            "mean": r.get("series_mean"), "usualMean": r.get("usual_mean"), "ratio": r.get("ratio"),
            "flagged": bool(r.get("flagged")), "lastChecked": r.get("last_checked_date"),
            "correctUnit": r.get("correct_unit"), "reviewerEmail": r.get("reviewer_email"),
            "reviewedDate": r.get("reviewed_date")}


@logger_review.get("/logger-review/api/unit-review")
def list_unit_review():
    reviewer_or_401()
    rows = [r for r in store().list_unit_reviews() if is_open(r["submissionid"])]
    with _unit_lock:
        refresh = dict(_unit_refresh)
    checked = [r["last_checked_date"] for r in rows if r.get("last_checked_date")]
    return jsonify({"items": [unit_json(r) for r in rows], "options": store().unit_options(),
                    "factor": unit_review.FACTOR, "lastChecked": max(checked) if checked else None, "refresh": refresh})


def unit_writes_blocked_while_testing():
    """While the app writes reviews to the *_test tables (store.TEST_SUFFIX set), nothing may write to
    the real sde.tbl_wq_logger_unit_review table either. The page never calls these routes."""
    if store_tables.TEST_SUFFIX:
        raise ApiError(403, "disabled_during_testing",
                       "Unit review changes are turned off while the app is being tested.")


@logger_review.post("/logger-review/api/unit-review/refresh")
def post_unit_refresh():
    user = reviewer_or_401()
    unit_writes_blocked_while_testing()
    started = start_unit_refresh(current_app._get_current_object(), user)
    with _unit_lock:
        refresh = dict(_unit_refresh)
    return jsonify({"started": started, "refresh": refresh}), 202


@logger_review.put("/logger-review/api/unit-review/<int:objectid>")
def put_unit(objectid):
    user = reviewer_or_401()
    unit_writes_blocked_while_testing()
    body = json_body()
    unit = body.get("correctUnit")
    if unit is not None and not isinstance(unit, str):
        raise ValidationError("correctUnit must be a unit or null")
    unit = (unit or "").strip() or None
    row = store().get_unit_review(objectid)
    if row is None or not is_open(row["submissionid"]):
        raise ApiError(404, "not_found", "That series is not in the unit review list.")
    if unit is not None and unit not in store().unit_options().get(row["parameter"], []):
        raise ValidationError(f"{unit} is not an allowed unit for {row['parameter']}")
    store().save_unit(objectid, unit, user)
    saved = next((r for r in store().list_unit_reviews() if r["objectid"] == objectid), None)
    return jsonify({"item": unit_json(saved) if saved else None})


def _station_norm(v):
    try:
        return f"{float(v):g}"
    except (TypeError, ValueError):
        return str(v)


def _series_key_for(item, payload):
    """The payload series key of a unit review item, or None. Station numbers match as numbers."""
    series = (payload or {}).get("series", {})
    want = (str(item.get("siteid") or ""), _station_norm(item.get("stationno")), str(item.get("sensortype") or ""),
            str(item.get("sensorid") or ""), item["parameter"], item["recorded_unit"])
    for key in series:
        parts = key.split("|")
        if len(parts) == 6 and (parts[0], _station_norm(parts[1]), *parts[2:]) == want:
            return key
    return None


def submission_unit_rows(sid):
    rows = [r for r in store().list_unit_reviews() if str(r["submissionid"]) == str(sid)]
    if not rows or not is_open(sid):
        raise ApiError(404, "not_found", "That submission is not in the unit review list.")
    return rows


@logger_review.get("/logger-review/api/unit-review/submissions/<sid>")
def get_unit_submission(sid):
    reviewer_or_401()
    sid = validation.submission_id(sid)
    unit_rows = submission_unit_rows(sid)
    rows = load_rows(sid)
    sites = store().fetch_sites([r.get("siteid") for r in rows])
    try:
        data = sr.build_submission(sid, rows, sites, default_thresholds())
    except sr.DataError as e:
        raise ApiError(422, "bad_data", str(e)) from None
    items = [{**unit_json(r), "seriesKey": _series_key_for(r, data)} for r in unit_rows]
    return jsonify({"submission": data, "items": items})


@logger_review.put("/logger-review/api/unit-review/submissions/<sid>/confirm")
def confirm_unit_submission(sid):
    user = reviewer_or_401()
    unit_writes_blocked_while_testing()
    sid = validation.submission_id(sid)
    body = json_body()
    units = body.get("units")
    if not isinstance(units, dict):
        raise ValidationError("units must be an object of objectid to unit")
    rows = submission_unit_rows(sid)
    allowed = store().unit_options()
    by_id = {str(r["objectid"]): r for r in rows}
    if set(units) - set(by_id):
        raise ValidationError("units has a series that is not in this submission")
    updates = []
    for oid, r in by_id.items():
        unit = units.get(oid)
        if not isinstance(unit, str) or not unit.strip():
            raise ValidationError("Choose a unit for every parameter before confirming.")
        unit = unit.strip()
        if unit not in allowed.get(r["parameter"], []):
            raise ValidationError(f"{unit} is not an allowed unit for {r['parameter']}")
        updates.append((r["objectid"], unit))
    store().save_units(updates, user)
    fresh = [unit_json(r) for r in submission_unit_rows(sid)]
    return jsonify({"items": fresh})


@logger_review.errorhandler(Exception)
def unexpected(exc):
    from werkzeug.exceptions import HTTPException
    if isinstance(exc, HTTPException):
        return exc
    current_app.logger.error("Logger review error: %s", type(exc).__name__)
    return jsonify({"error": {"code": "server_error", "message": "Something went wrong."}}), 500
