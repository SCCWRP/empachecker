"""True and specific conductivity are separate raw columns that share the conductivity thresholds and unit."""
from datetime import datetime, timedelta

from proj.logger_review_lib import series as sr
from proj.logger_review_lib import unit_change, unit_review


def _rows(column, n=30):
    t0 = datetime(2025, 1, 1)
    return [{"objectid": i, "siteid": "NC-BOL", "stationno": 1, "sensortype": "CTD", "sensorid": "X1",
             "samplecollectiontimestamp": (t0 + timedelta(minutes=15 * i)).isoformat(),
             "samplecollectiontimezone": "UTC", column: 30.0 + (i % 3) * 0.1, "raw_conductivity_unit": "mS/cm"}
            for i in range(n)]


def test_each_column_makes_its_own_series_with_conductivity_thresholds():
    cfg = sr.load_defaults()
    for column, parameter in (("raw_true_conductivity", "true_conductivity"),
                              ("raw_specific_conductivity", "specific_conductivity")):
        out = sr.build_series(sr.normalize_rows(_rows(column)), cfg)
        assert [s.parameter for s in out] == [parameter]
        assert out[0].unit == "mS/cm" and out[0].known_units
        assert out[0].defaults["range"]["fail_max"] == cfg["conductivity"]["range"]["fail_max"]


def test_unit_column_and_lookup_are_shared():
    for p in ("true_conductivity", "specific_conductivity"):
        assert unit_change.unit_column(p) == "raw_conductivity_unit"
        assert unit_review.UNIT_COLUMNS[p] == "raw_conductivity_unit"
        assert unit_review.LOOKUPS[p] == "lu_conductivity_unit"
