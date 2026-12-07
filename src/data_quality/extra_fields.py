"""The one rule for "this raw message carries an extra field" (decision D45).

A raw message has an extra field when its payload is a JSON object with at least one key that is
not one of the seven contract fields. The batch counter (src/batch/metrics.py) and the run
reconciliation (scripts/reconcile_run.py) both use this module, so they cannot disagree.
"""
import json

from src.data_quality.event_validation import REQUIRED_FIELDS


def has_extra_field(raw_payload) -> bool:
    """Python form of the rule, for one payload string."""
    try:
        value = json.loads(raw_payload)
    except (TypeError, ValueError):
        return False
    return isinstance(value, dict) and any(key not in REQUIRED_FIELDS for key in value)


def extra_field_condition(payload_column="raw_payload"):
    """Spark form of the rule: a boolean Column, true when the payload has an extra key."""
    from pyspark.sql import functions as F  # imported here so the Python form needs no Spark

    keys = F.map_keys(F.from_json(payload_column, "map<string,string>"))
    return F.size(F.array_except(keys, F.array(*[F.lit(f) for f in REQUIRED_FIELDS]))) > 0
