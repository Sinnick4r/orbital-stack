"""Unit tests for orbital.quality.orbit_gap_schemas.

Validate that the orbit_gap output schema accepts well-formed long-format
gap tables and rejects malformed ones (bad metric, bad country_source,
wrong column order, implausible year, non-positive value, empty input).
"""

from __future__ import annotations

from typing import Any

import polars as pl
import pytest

from orbital.quality.orbit_gap_schemas import (
    ORBIT_GAP_COLUMN_ORDER,
    ORBIT_GAP_SCHEMA_MAJOR_VERSION,
    ORBIT_GAP_SCHEMA_VERSION,
    OrbitGapSchemaValidationError,
    validate_orbit_gap,
)


def _valid_row(**overrides: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "year": 2023,
        "country": "USA",
        "country_source": "unoosa",
        "metric": "gap_strict",
        "value": 42,
    }
    base.update(overrides)
    return base


def _df(rows: list[dict[str, Any]]) -> pl.DataFrame:
    schema = {
        "year": pl.Int32(),
        "country": pl.String(),
        "country_source": pl.String(),
        "metric": pl.String(),
        "value": pl.Int64(),
    }
    return pl.DataFrame(rows, schema=schema)


# ===== version + column order constants =====


def test_schema_version_is_semver() -> None:
    parts = ORBIT_GAP_SCHEMA_VERSION.split(".")
    assert len(parts) == 3
    assert all(p.isdigit() for p in parts)


def test_major_version_matches_string() -> None:
    assert ORBIT_GAP_SCHEMA_VERSION.startswith(f"{ORBIT_GAP_SCHEMA_MAJOR_VERSION}.")


def test_column_order_has_five_entries() -> None:
    assert len(ORBIT_GAP_COLUMN_ORDER) == 5


# ===== happy path =====


def test_validates_well_formed_row() -> None:
    result = validate_orbit_gap(_df([_valid_row()]))
    assert result.height == 1


def test_validates_all_four_metrics() -> None:
    rows = [
        _valid_row(metric="gap_strict", country_source="unoosa"),
        _valid_row(metric="n_registered", country_source="unoosa"),
        _valid_row(metric="gap_wide", country_source="celestrak", country="US"),
        _valid_row(metric="n_payloads_celestrak", country_source="celestrak", country="US"),
    ]
    result = validate_orbit_gap(_df(rows))
    assert result.height == 4


def test_validates_both_country_sources() -> None:
    rows = [
        _valid_row(country_source="unoosa"),
        _valid_row(country_source="celestrak", country="US"),
    ]
    result = validate_orbit_gap(_df(rows))
    assert result.height == 2


# ===== rejections =====


def test_rejects_empty_dataframe() -> None:
    with pytest.raises(OrbitGapSchemaValidationError, match="empty"):
        validate_orbit_gap(_df([]))


def test_rejects_unknown_metric() -> None:
    with pytest.raises(OrbitGapSchemaValidationError):
        validate_orbit_gap(_df([_valid_row(metric="bogus_metric")]))


def test_rejects_unknown_country_source() -> None:
    with pytest.raises(OrbitGapSchemaValidationError):
        validate_orbit_gap(_df([_valid_row(country_source="wikipedia")]))


def test_rejects_zero_value() -> None:
    """Zero cells should never reach the output; value must be positive."""
    with pytest.raises(OrbitGapSchemaValidationError):
        validate_orbit_gap(_df([_valid_row(value=0)]))


def test_rejects_negative_value() -> None:
    with pytest.raises(OrbitGapSchemaValidationError):
        validate_orbit_gap(_df([_valid_row(value=-5)]))


def test_rejects_pre_sputnik_year() -> None:
    with pytest.raises(OrbitGapSchemaValidationError):
        validate_orbit_gap(_df([_valid_row(year=1950)]))


def test_rejects_implausible_future_year() -> None:
    with pytest.raises(OrbitGapSchemaValidationError, match="implausible"):
        validate_orbit_gap(_df([_valid_row(year=3000)]))


def test_rejects_reordered_columns() -> None:
    df = _df([_valid_row()]).select("value", "metric", "country_source", "country", "year")
    with pytest.raises(OrbitGapSchemaValidationError, match="column order"):
        validate_orbit_gap(df)


def test_rejects_null_country() -> None:
    """Country must be present; a gap row without a country is malformed."""
    df = _df([_valid_row()]).with_columns(pl.lit(None, dtype=pl.String()).alias("country"))
    with pytest.raises(OrbitGapSchemaValidationError):
        validate_orbit_gap(df)


def test_rejects_non_dataframe() -> None:
    with pytest.raises(AssertionError):
        validate_orbit_gap([{"year": 2023}])  # type: ignore[arg-type]
