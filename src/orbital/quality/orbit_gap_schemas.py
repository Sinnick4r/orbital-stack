"""Pandera schema for the orbit_gap enriched dataset.

Runtime enforcement of the long-format registration-gap table emitted
by ``orbital.analysis.orbit_gap.compute_orbit_gap``. Each row is a
``(year, country, country_source, metric)`` cell with an integer
``value``.

This is a derived/enriched output, not a public cross-source contract
like the canonical, so it has its own lightweight schema and versioning
independent of ``canonical_schema``. The metric semantics are fixed by
ADR-015 (orbit_gap reports per year without filtering registration lag).
"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Final

import pandera.polars as pa
import polars as pl
from pandera.errors import SchemaError, SchemaErrors

from orbital.analysis.orbit_gap import ORBIT_GAP_METRICS

__all__ = [
    "ORBIT_GAP_COLUMN_ORDER",
    "ORBIT_GAP_SCHEMA_MAJOR_VERSION",
    "ORBIT_GAP_SCHEMA_VERSION",
    "OrbitGapSchema",
    "OrbitGapSchemaValidationError",
    "validate_orbit_gap",
]

# Semantic version of the orbit_gap output schema. Independent of the
# canonical schema version.
ORBIT_GAP_SCHEMA_VERSION: Final[str] = "1.0.0"
ORBIT_GAP_SCHEMA_MAJOR_VERSION: Final[int] = 1

# Column order of the long-format output.
ORBIT_GAP_COLUMN_ORDER: Final[tuple[str, ...]] = (
    "year",
    "country",
    "country_source",
    "metric",
    "value",
)

# The two country vocabularies a row may use (ADR-015): UNOOSA for the
# strict-gap side, Celestrak for the wide-gap side.
_VALID_COUNTRY_SOURCES: Final[tuple[str, ...]] = ("unoosa", "celestrak")

# Lower bound for the launch year. The first artificial satellite,
# Sputnik 1, launched 1957; nothing in the registry predates it.
_MIN_LAUNCH_YEAR: Final[int] = 1957
# Upper bound: allow a small margin beyond the current year for snapshots
# taken near a year boundary or for objects with a future-dated launch
# record. Computed at validation time.
_MAX_YEAR_MARGIN: Final[int] = 1


class OrbitGapSchemaValidationError(ValueError):
    """Raised when an orbit_gap DataFrame fails schema validation."""


class OrbitGapSchema(pa.DataFrameModel):
    """Long-format registration-gap table.

    One row per ``(year, country, country_source, metric)`` cell, with
    a positive integer ``value``. See ADR-015 for the metric design.
    """

    year: pl.Int32 = pa.Field(
        ge=_MIN_LAUNCH_YEAR,
        description="Launch year (coalesce of UNOOSA then Celestrak launch date).",
    )
    country: str = pa.Field(
        nullable=False,
        description="Country string, verbatim from the source named in country_source.",
    )
    country_source: str = pa.Field(
        isin=list(_VALID_COUNTRY_SOURCES),
        description="Which source's vocabulary the country comes from (ADR-015).",
    )
    metric: str = pa.Field(
        isin=list(ORBIT_GAP_METRICS),
        description="One of the four orbit_gap metrics.",
    )
    value: pl.Int64 = pa.Field(
        gt=0,
        description="Object count for this cell. Always positive; zero cells are dropped.",
    )

    class Config:
        """Pandera config: strict column set, no coercion."""

        strict = True
        coerce = False


def validate_orbit_gap(df: pl.DataFrame) -> pl.DataFrame:
    """Validate a DataFrame against ``OrbitGapSchema``.

    Args:
        df: DataFrame produced by
            ``orbital.analysis.orbit_gap.compute_orbit_gap``.

    Returns:
        The validated DataFrame, unchanged (Pandera strict mode is pure).

    Raises:
        OrbitGapSchemaValidationError: On empty input, column-order
            mismatch, or any schema violation.
    """
    assert isinstance(df, pl.DataFrame), f"expected pl.DataFrame, got {type(df).__name__}"
    if df.height == 0:
        raise OrbitGapSchemaValidationError("refusing to validate an empty DataFrame")

    if tuple(df.columns) != ORBIT_GAP_COLUMN_ORDER:
        raise OrbitGapSchemaValidationError(
            f"column order mismatch: got {tuple(df.columns)}, expected {ORBIT_GAP_COLUMN_ORDER}"
        )

    # The year upper bound depends on the current date, so check it here
    # rather than as a static Pandera field constraint. Use UTC because
    # all upstream sources operate in UTC.
    max_year = datetime.now(tz=UTC).date().year + _MAX_YEAR_MARGIN
    over = df.filter(pl.col("year") > max_year)
    if over.height > 0:
        raise OrbitGapSchemaValidationError(
            f"{over.height} rows have year > {max_year} (implausible launch year)"
        )

    try:
        validated = OrbitGapSchema.validate(df, lazy=True)
    except (SchemaError, SchemaErrors) as exc:
        raise OrbitGapSchemaValidationError(str(exc)) from exc

    assert isinstance(validated, pl.DataFrame), (
        f"pandera returned {type(validated).__name__}, expected pl.DataFrame"
    )
    assert validated.height == df.height, "row count changed during validation"
    return validated
