"""Input validation for the review endpoints."""
import math
import re
from datetime import datetime

STATUSES = ("draft", "needs_another_qa", "finalized", "rejected")
DECISIONS = ("finalized", "needs_another_qa", "rejected")
LIST_STATUSES = STATUSES + ("not_reviewed",)
MAX_PERIODS = 1000
MAX_NOTES = 20000
MAX_REVIEWED = 200
MAX_KEY = 300
MAX_PERIOD_NOTE = 1000
MAX_SCOPE = 50
PARAMETER_NAME = re.compile(r"^[a-z][a-z0-9_]{0,59}$")
MAX_UNIT = 50
THRESHOLD_FIELDS = {
    "range": ("fail_min", "suspect_min", "suspect_max", "fail_max"),
    "spike": ("suspect", "fail"),
    "roc": ("suspect_sd", "fail_sd", "min_step"),
    "flatline": ("suspect_n", "fail_n", "tol"),
}
STAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}(:\d{2})?$")


class ValidationError(ValueError):
    pass


def is_number(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)


def submission_id(value):
    try:
        sid = int(value)
    except (TypeError, ValueError):
        raise ValidationError("Submission id must be an integer") from None
    if str(sid) != str(value).strip() or not 0 < sid < 2**31:
        raise ValidationError("Submission id must be a positive integer")
    return sid


def stamp(value, what):
    if not isinstance(value, str) or not STAMP.match(value.strip().replace(" ", "T")):
        raise ValidationError(f"{what} must look like 2024-04-01T08:30:00")
    v = value.strip().replace(" ", "T")
    v = v + ":00" if len(v) == 16 else v
    try:
        datetime.strptime(v, "%Y-%m-%dT%H:%M:%S")
    except ValueError:
        raise ValidationError(f"{what} is not a real date and time") from None
    return v


def parameter_scope(value, name):
    """None (every parameter) or a non-empty list of parameter names such as "do" or "h2otemp"."""
    if value is None:
        return None
    if not isinstance(value, list) or not value:
        raise ValidationError(f"{name} must be null (all parameters) or a list of at least one parameter")
    if len(value) > MAX_SCOPE:
        raise ValidationError(f"{name} has more than {MAX_SCOPE} parameters")
    out = []
    for i, k in enumerate(value):
        if not isinstance(k, str) or not PARAMETER_NAME.match(k):
            raise ValidationError(f"{name}[{i}] must be a parameter name such as do or h2otemp")
        if k not in out:
            out.append(k)
    return sorted(out)


def periods(value, name):
    """[{"start", "end"}] plus "parameters" (only when the period is limited to some parameters) and "note" (only
    when there is one). Both ends are inclusive, so start == end is one reading."""
    if not isinstance(value, list):
        raise ValidationError(f"{name} must be a list")
    if len(value) > MAX_PERIODS:
        raise ValidationError(f"{name} has more than {MAX_PERIODS} periods")
    out = []
    for i, p in enumerate(value):
        if not isinstance(p, dict):
            raise ValidationError(f"{name}[{i}] must be an object with start and end")
        start, end = stamp(p.get("start"), f"{name}[{i}].start"), stamp(p.get("end"), f"{name}[{i}].end")
        if start > end:
            raise ValidationError(f"{name}[{i}] starts after it ends")
        period = {"start": start, "end": end}
        parameters = parameter_scope(p.get("parameters"), f"{name}[{i}].parameters")
        if parameters is not None:
            period["parameters"] = parameters
        note = p.get("note")
        if note is not None and not isinstance(note, str):
            raise ValidationError(f"{name}[{i}].note must be text")
        if note and note.strip():
            if len(note) > MAX_PERIOD_NOTE:
                raise ValidationError(f"{name}[{i}].note is too long")
            period["note"] = note
        out.append(period)
    return out


def thresholds(value):
    """None, or {series key: {test: {field: number or null}, "unit": the unit the reviewer chose,
    "unit_request_sent": the unit a change request email was sent for}}."""
    if value is None:
        return None
    if not isinstance(value, dict):
        raise ValidationError("thresholds must be an object or null")
    out = {}
    for key, block in value.items():
        if not isinstance(key, str) or not key or len(key) > 400:
            raise ValidationError("thresholds has an invalid series key")
        if not isinstance(block, dict):
            raise ValidationError(f"thresholds[{key}] must be an object")
        clean = {}
        for test, fields in block.items():
            if test in ("unit", "unit_request_sent"):
                if fields is not None and (not isinstance(fields, str) or len(fields.strip()) > MAX_UNIT):
                    raise ValidationError(f"thresholds[{key}].{test} must be text of at most {MAX_UNIT} characters")
                if fields and fields.strip():
                    clean[test] = fields.strip()
                continue
            if test not in THRESHOLD_FIELDS:
                raise ValidationError(f"thresholds[{key}] has an unknown test {test!r}")
            if fields is None:
                fields = {}
            if not isinstance(fields, dict):
                raise ValidationError(f"thresholds[{key}].{test} must be an object")
            clean[test] = {}
            for name, v in fields.items():
                if name not in THRESHOLD_FIELDS[test]:
                    raise ValidationError(f"thresholds[{key}].{test} has an unknown field {name!r}")
                if v is not None and not is_number(v):
                    raise ValidationError(f"thresholds[{key}].{test}.{name} must be a number or null")
                clean[test][name] = v
        out[key] = clean
    return out


def reviewed_parameters(value):
    """A list of series keys the reviewer ticked as reviewed. Missing means none (old clients)."""
    if value is None:
        return []
    if not isinstance(value, list):
        raise ValidationError("reviewedParameters must be a list")
    if len(value) > MAX_REVIEWED:
        raise ValidationError(f"reviewedParameters has more than {MAX_REVIEWED} entries")
    out = []
    for i, k in enumerate(value):
        if not isinstance(k, str) or not k or len(k) > MAX_KEY:
            raise ValidationError(f"reviewedParameters[{i}] must be a series key of at most {MAX_KEY} characters")
        if k not in out:
            out.append(k)
    return out


def review_body(body):
    """The draft: notes, removeFails, optional removeFailsParameters, removedPeriods, keptPeriods, optional reviewedParameters and thresholds."""
    if not isinstance(body, dict):
        raise ValidationError("The request body must be a JSON object")
    missing = [k for k in ("notes", "removeFails", "removedPeriods", "keptPeriods") if k not in body]
    if missing:
        raise ValidationError("Missing " + ", ".join(missing))
    if not isinstance(body["notes"], str):
        raise ValidationError("notes must be text")
    if len(body["notes"]) > MAX_NOTES:
        raise ValidationError("notes are too long")
    if not isinstance(body["removeFails"], bool):
        raise ValidationError("removeFails must be true or false")
    return {"notes": body["notes"], "removeFails": body["removeFails"],
            "removeFailsParameters": parameter_scope(body.get("removeFailsParameters"), "removeFailsParameters"),
            "removedPeriods": periods(body["removedPeriods"], "removedPeriods"),
            "keptPeriods": periods(body["keptPeriods"], "keptPeriods"),
            "reviewedParameters": reviewed_parameters(body.get("reviewedParameters")),
            "thresholds": thresholds(body.get("thresholds"))}


def decision_body(body):
    """(decision, note). The note is the reason given with a rejection, or None."""
    if not isinstance(body, dict):
        raise ValidationError("The request body must be a JSON object")
    d = body.get("decision")
    if d not in DECISIONS:
        raise ValidationError("decision must be one of " + ", ".join(DECISIONS))
    note = body.get("note")
    if note is not None and (not isinstance(note, str) or len(note) > MAX_NOTES):
        raise ValidationError("note must be text")
    return d, (note.strip() if isinstance(note, str) and note.strip() else None)
