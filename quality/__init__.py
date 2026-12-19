"""Record validation shared by ingestion, ETL, and streaming."""

import json
import math
import re
from datetime import date, datetime

import db as database

TYPES = {"str", "integer", "number", "boolean", "timestamp", "object"}
FORMATS = {"email", "date", "timestamp", "severity"}
CONSTRAINTS = {"gt", "gte", "lt", "lte", "min_length", "max_length"}
SEVERITIES = {"low", "medium", "high", "critical", "info", "informational"}


def validate_spec(spec):
    if not isinstance(spec, dict) or set(spec) - {
            "required", "types", "allowed", "formats", "constraints", "fields"}:
        raise ValueError(
            "Quality accepts required, types, allowed, formats, constraints, and fields checks")
    required = spec.get("required", [])
    kinds = spec.get("types", {})
    allowed = spec.get("allowed", {})
    formats = spec.get("formats", {})
    constraints = spec.get("constraints", {})
    fields = spec.get("fields")
    if not isinstance(required, list) or not all(isinstance(key, str) for key in required):
        raise ValueError("Quality required fields must be a list of field names")
    if not isinstance(kinds, dict) or not all(
            isinstance(kind, str) and kind in TYPES for kind in kinds.values()):
        raise ValueError("Unsupported quality type")
    if not isinstance(allowed, dict) or not all(isinstance(values, list)
                                               for values in allowed.values()):
        raise ValueError("Allowed values must be lists")
    if not isinstance(formats, dict) or not all(
            isinstance(key, str) and isinstance(value, str) and value in FORMATS
            for key, value in formats.items()):
        raise ValueError("Quality formats must be email, date, timestamp, or severity")
    if not isinstance(constraints, dict):
        raise ValueError("Quality constraints must be an object")
    for field, rules in constraints.items():
        if not isinstance(field, str) or not isinstance(rules, dict) or set(rules) - CONSTRAINTS:
            raise ValueError(f"Invalid constraints for {field}")
        for rule, value in rules.items():
            if rule in {"min_length", "max_length"}:
                if type(value) is not int or value < 0:
                    raise ValueError(f"{field}.{rule} must be a non-negative integer")
            elif (isinstance(value, bool) or not isinstance(value, (int, float))
                  or not math.isfinite(value)):
                raise ValueError(f"{field}.{rule} must be a finite number")
    if fields is not None and (
            not isinstance(fields, list)
            or not all(isinstance(field, str) for field in fields)
            or len(set(fields)) != len(fields)):
        raise ValueError("Quality fields must be a list of unique field names")
    return spec


def _number(value):
    if isinstance(value, bool):
        raise ValueError
    try:
        number = float(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise ValueError from exc
    if not math.isfinite(number):
        raise ValueError
    return number


def _valid_date(value):
    if not isinstance(value, str):
        return False
    try:
        date.fromisoformat(value)
        return True
    except ValueError:
        return False


def _valid_timestamp(value):
    if not isinstance(value, str):
        return False
    try:
        datetime.fromisoformat(value.replace("Z", "+00:00"))
        return True
    except ValueError:
        return False


def _valid_format(value, format_name):
    if format_name == "email":
        return (isinstance(value, str) and len(value) <= 254
                and re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", value) is not None)
    if format_name == "date":
        return _valid_date(value)
    if format_name == "timestamp":
        return _valid_timestamp(value)
    if format_name == "severity":
        return isinstance(value, str) and value.casefold() in SEVERITIES
    return False


def _valid_type(value, kind):
    if kind == "integer":
        if type(value) is int:
            return True
        return isinstance(value, str) and re.fullmatch(r"[+-]?\d+", value.strip()) is not None
    if kind == "number":
        try:
            _number(value)
            return True
        except ValueError:
            return False
    if kind == "boolean":
        return type(value) is bool or (
            isinstance(value, str) and value.casefold() in {"true", "false"})
    if kind == "object":
        return isinstance(value, dict)
    if kind == "timestamp":
        try:
            datetime.fromisoformat(value)
            return True
        except (TypeError, ValueError):
            return False
    return isinstance(value, str)


def validate_record_errors(record, spec):
    if not isinstance(record, dict):
        return ["Record must be an object"]
    errors = []
    fields = spec.get("fields")
    if fields is not None:
        errors.extend(f"Unexpected field: {field}" for field in record if field not in fields)
    for field in spec.get("required", ()):
        value = record.get(field)
        if value is None or (isinstance(value, str) and not value.strip()):
            errors.append(f"Required field is missing: {field}")
    for field, kind in spec.get("types", {}).items():
        value = record.get(field)
        if value is not None and not _valid_type(value, kind):
            errors.append(f"Invalid {kind} field: {field}")
    for field, values in spec.get("allowed", {}).items():
        if record.get(field) not in values:
            errors.append(f"Field is outside its allowed values: {field}")
    for field, format_name in spec.get("formats", {}).items():
        value = record.get(field)
        if value is not None and not _valid_format(value, format_name):
            errors.append(f"Invalid {format_name} field: {field}")
    for field, rules in spec.get("constraints", {}).items():
        value = record.get(field)
        if value is None:
            continue
        for rule, boundary in rules.items():
            if rule in {"min_length", "max_length"}:
                actual = len(value) if isinstance(value, (str, list, tuple)) else None
                valid = actual is not None and (
                    actual >= boundary if rule == "min_length" else actual <= boundary)
            else:
                try:
                    actual = _number(value)
                except ValueError:
                    errors.append(f"Invalid numeric value for constraint: {field}")
                    break
                valid = {
                    "gt": actual > boundary,
                    "gte": actual >= boundary,
                    "lt": actual < boundary,
                    "lte": actual <= boundary,
                }[rule]
            if not valid:
                errors.append(f"Constraint {rule} failed: {field}")
    return errors


def validate_record(record, spec):
    errors = validate_record_errors(record, spec)
    if errors:
        raise ValueError(errors[0])


def validate_records(records, spec, unique_by=(), references=None):
    """Return accepted records and one-based indexed rejections with explicit errors."""
    accepted, rejected, seen = [], [], set()
    references = references or {}
    for row_number, record in enumerate(records, start=1):
        errors = validate_record_errors(record, spec)
        for field, values in references.items():
            if record.get(field) not in values:
                errors.append(f"Unknown reference for {field}: {record.get(field)}")
        if unique_by and not errors:
            key_values = tuple(record.get(field) for field in unique_by)
            if any(value in (None, "") for value in key_values):
                errors.append("Business key contains a missing value")
            else:
                key = json.dumps(key_values, ensure_ascii=False, sort_keys=True,
                                 separators=(",", ":"), allow_nan=False)
                if key in seen:
                    errors.append("Duplicate business key: " + ", ".join(unique_by))
                else:
                    seen.add(key)
        if errors:
            rejected.append({"row_number": row_number, "record": record, "errors": errors})
        else:
            accepted.append(record)
    return accepted, rejected


def record_error(con, ctx, row_number, message, payload=None, dataset_id=None):
    placeholder = "?::jsonb" if database.is_postgres() else "?"
    serialized = json.dumps(payload, ensure_ascii=False, default=str, allow_nan=False)
    con.execute("INSERT INTO record_errors(run_id,task,dataset_id,row_number,"
                f"error,payload,created_at) VALUES (?,?,?,?,?,{placeholder},?)",
                (ctx["run_id"], ctx.get("task", "ingest_dataset"), dataset_id,
                 row_number, str(message)[:2000], serialized, database.utc_now()))
