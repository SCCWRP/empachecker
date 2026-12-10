"""The SQL text and email for a reviewer's unit change request.

The app never changes the raw table. It builds an UPDATE script for the data manager to read and run.
Column names come only from the fixed parameter list (series.PARAMS) and the fixed identity columns,
never from the request. String literals are quoted by doubling single quotes, and control characters
are rejected.
"""
import re

from . import series as sr
from .validation import ValidationError

RAW = "sde.tbl_wq_logger_raw"
IDENTITY_COLUMNS = ("siteid", "stationno", "sensortype", "sensorid")
NOT_RECORDED = "Not recorded"
CONTROL = re.compile(r"[\x00-\x1f\x7f]")


def unit_column(parameter):
    if parameter not in sr.PARAMS:
        raise ValidationError("Unknown parameter")
    return "raw_" + sr.base_param(parameter) + "_unit"


def quote(value):
    s = str(value)
    if CONTROL.search(s):
        raise ValidationError("A value has control characters and cannot go into a SQL script")
    return "'" + s.replace("'", "''") + "'"


def number_text(v):
    if isinstance(v, float) and v.is_integer():
        return str(int(v))
    return repr(v) if isinstance(v, float) else str(v)


def literal(v):
    if isinstance(v, bool):
        raise ValidationError("Unexpected value")
    return number_text(v) if isinstance(v, (int, float)) else quote(v)


def equals(column, value):
    return f"{column} is null" if value is None else f"{column} = {literal(value)}"


def unit_condition(column, values):
    """Match the recorded unit as stored: a NULL (or empty text) unit uses is null, never = ''."""
    parts = [equals(column, v) for v in sorted(values, key=lambda v: (v is not None, str(v)))]
    return parts[0] if len(parts) == 1 else "(" + " or ".join(parts) + ")"


def recorded_label(values):
    texts = [v for v in values if v not in (None, "")]
    return texts[0] if texts else NOT_RECORDED


def station_text(v):
    return "null" if v is None else (number_text(v) if isinstance(v, (int, float)) else str(v))


def build_sql(sid, identity, parameter, old_values, new_unit, count, user, stamp):
    """identity = (siteid, stationno, sensortype, sensorid) as in the raw rows."""
    col = unit_column(parameter)
    site, station, stype, sid_ = identity
    for v in (user, stamp, *map(str, identity)):
        if CONTROL.search(str(v)):
            raise ValidationError("A value has control characters and cannot go into a SQL script")
    old = recorded_label(old_values)
    eq = [equals(c, v) for c, v in zip(IDENTITY_COLUMNS, identity)]
    update_where = (f"where submissionid = {int(sid)} and " + " and ".join(eq[:3]) + "\n  and " + eq[3]
                    + " and " + unit_condition(col, old_values))
    lines = [
        "-- Logger review unit change request",
        f"-- Submission {int(sid)}, {site} station {station_text(station)}, {stype} {sid_}, column raw_{parameter}",
        f"-- Requested by {user} on {stamp}; recorded unit '{old}' -> '{new_unit}'",
        f"-- Privilege needed: UPDATE on {RAW}",
        "begin;",
        f"-- Expected: UPDATE {count}",
        f"update {RAW}",
        f"set {col} = {quote(new_unit)}",
        update_where + ";",
        "commit;",
        "",
        f"-- Verify (read only): expect {count} rows with the new unit",
        f"select {col}, count(*) from {RAW}",
        f"where submissionid = {int(sid)} and " + " and ".join(eq) + " group by 1;",
    ]
    return "\n".join(lines) + "\n"


def build_email(sid, identity, parameter, old_values, new_unit, count, user, stamp, link, sql):
    site, station, stype, sid_ = identity
    old = recorded_label(old_values)
    subject = f"Logger review unit change: submission {int(sid)} raw_{parameter} {old} to {new_unit}"
    body = (f"{user} asked to change the recorded unit of raw_{parameter} from '{old}' to '{new_unit}' "
            f"for submission {int(sid)} ({site} station {station_text(station)}, {stype} {sid_}).\n"
            f"It affects {count} rows of {RAW}. The app did not change the raw table; run the SQL below to apply it.\n"
            f"Logger review tool: {link}\n\n{sql}")
    return subject, body
