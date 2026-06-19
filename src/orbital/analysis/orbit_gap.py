"""Compute the registration-gap metric from the canonical dataset.

The registration gap is the project's headline finding: objects that
are physically in orbit (tracked by Celestrak) but not registered with
the UN under the 1976 Registration Convention. This module aggregates
the canonical dataset into a long-format table of gap metrics by
``(year, country, country_source, metric)``.

Two gap definitions are computed, each living in its own source
vocabulary because UNOOSA and Celestrak name countries differently
(``USA`` vs ``US``, ``USSR`` vs ``CIS``, ``China`` vs ``PRC``). Until a
country-equivalence table exists, the two gaps are NOT comparable
across the country axis, and the ``country_source`` column makes that
explicit rather than silently mixing vocabularies.

    - ``gap_strict``: objects present in BOTH sources but flagged
      ``un_registered = False``. Highest confidence: both sources agree
      the object exists; only the registration status is in question.
      Country comes from ``state_unoosa`` (the legal registry field).

    - ``gap_wide``: payloads that Celestrak tracks but that have no
      UNOOSA counterpart at all (``unmatched_celestrak`` with
      ``object_type_celestrak == "PAY"``). Filtered to payloads because
      debris and rocket bodies are not registrable "space objects";
      including them would inflate the gap roughly 15x. Country comes
      from ``country_celestrak``.

Denominators are included so the counts are interpretable as rates
rather than bare absolutes:

    - ``n_registered``: matched objects with ``un_registered = True``.
      The denominator for ``gap_strict`` (UNOOSA vocabulary).
    - ``n_payloads_celestrak``: all Celestrak payloads for the cell,
      matched or not. The denominator for ``gap_wide`` (Celestrak
      vocabulary).

The year is derived once via ``coalesce(launch_date_unoosa,
launch_date_celestrak)`` so it is consistent across all metrics, even
though the country axis is not.

This module does no I/O. The caller passes the loaded canonical
DataFrame and persists the result.

References:
    - PLAN.md 2.6: OrbitGap is the project's principal metric.
    - ADR-011: object_type_celestrak, required for the payload filter.
"""

from __future__ import annotations

from typing import Final

import polars as pl
import structlog

__all__ = ["ORBIT_GAP_METRICS", "compute_orbit_gap"]

_log = structlog.get_logger()

# The four metric names emitted in the `metric` column.
ORBIT_GAP_METRICS: Final[tuple[str, ...]] = (
    "gap_strict",
    "n_registered",
    "gap_wide",
    "n_payloads_celestrak",
)

# Match sources that mean "present in both UNOOSA and Celestrak".
_MATCHED_SOURCES: Final[tuple[str, ...]] = ("cospar", "name_date", "fuzzy")

# SATCAT code for a payload (vs debris/rocket-body/unknown).
_PAYLOAD_CODE: Final[str] = "PAY"

# Columns the canonical input must contain for this computation.
_REQUIRED_COLUMNS: Final[frozenset[str]] = frozenset(
    {
        "match_source",
        "un_registered",
        "object_type_celestrak",
        "state_unoosa",
        "country_celestrak",
        "launch_date_unoosa",
        "launch_date_celestrak",
    }
)

# Output schema for the long-format gap table.
ORBIT_GAP_SCHEMA: Final[dict[str, pl.DataType]] = {
    "year": pl.Int32(),
    "country": pl.String(),
    "country_source": pl.String(),
    "metric": pl.String(),
    "value": pl.Int64(),
}


def compute_orbit_gap(canonical: pl.DataFrame) -> pl.DataFrame:
    """Compute registration-gap metrics in long format.

    Args:
        canonical: The canonical dataset as a Polars DataFrame,
            conforming to canonical_schema v1.1.0 (must include
            ``object_type_celestrak``).

    Returns:
        Long-format DataFrame with columns ``year``, ``country``,
        ``country_source``, ``metric``, ``value``. One row per
        non-zero ``(year, country, country_source, metric)`` cell.
        Empty (with correct schema) if the input is empty.

    Raises:
        ValueError: If ``canonical`` is not a DataFrame or is missing
            a required column.
    """
    _validate_input(canonical)

    if canonical.height == 0:
        _log.warning("orbit_gap_empty_input")
        return pl.DataFrame(schema=ORBIT_GAP_SCHEMA)

    _log.info("orbit_gap_start", rows=canonical.height)

    # Derive the launch year once, shared across all metrics.
    work = canonical.with_columns(
        pl.coalesce("launch_date_unoosa", "launch_date_celestrak")
        .dt.year()
        .cast(pl.Int32())
        .alias("_year")
    )

    strict_parts = _compute_strict_side(work)
    wide_parts = _compute_wide_side(work)

    result = pl.concat([strict_parts, wide_parts], how="vertical")

    # Drop cells with a null year (objects with no launch date in
    # either source cannot be bucketed) and zero-valued cells.
    result = result.filter(pl.col("year").is_not_null() & (pl.col("value") > 0)).sort(
        ["metric", "year", "country"]
    )

    assert set(result.columns) == set(ORBIT_GAP_SCHEMA), (
        f"orbit_gap output columns drifted: {result.columns}"
    )
    non_positive = result.filter(pl.col("value") <= 0).height
    assert non_positive == 0, (
        f"orbit_gap emitted {non_positive} non-positive values after filtering"
    )

    _log.info("orbit_gap_complete", output_rows=result.height)
    return result


def _compute_strict_side(work: pl.DataFrame) -> pl.DataFrame:
    """Gap_strict and its denominator, grouped by UNOOSA country.

    Both metrics live in the UNOOSA country vocabulary
    (``state_unoosa``), so they share ``country_source = "unoosa"``.
    """
    matched = work.filter(pl.col("match_source").is_in(_MATCHED_SOURCES))

    gap_strict = _aggregate_metric(
        matched.filter(pl.col("un_registered") == False),  # noqa: E712
        country_col="state_unoosa",
        country_source="unoosa",
        metric="gap_strict",
    )
    n_registered = _aggregate_metric(
        matched.filter(pl.col("un_registered") == True),  # noqa: E712
        country_col="state_unoosa",
        country_source="unoosa",
        metric="n_registered",
    )
    return pl.concat([gap_strict, n_registered], how="vertical")


def _compute_wide_side(work: pl.DataFrame) -> pl.DataFrame:
    """Gap_wide and its denominator, grouped by Celestrak country.

    Both metrics live in the Celestrak country vocabulary
    (``country_celestrak``), so they share
    ``country_source = "celestrak"``.
    """
    payloads = work.filter(pl.col("object_type_celestrak") == _PAYLOAD_CODE)

    gap_wide = _aggregate_metric(
        payloads.filter(pl.col("match_source") == "unmatched_celestrak"),
        country_col="country_celestrak",
        country_source="celestrak",
        metric="gap_wide",
    )
    n_payloads = _aggregate_metric(
        payloads,
        country_col="country_celestrak",
        country_source="celestrak",
        metric="n_payloads_celestrak",
    )
    return pl.concat([gap_wide, n_payloads], how="vertical")


def _aggregate_metric(
    df: pl.DataFrame,
    *,
    country_col: str,
    country_source: str,
    metric: str,
) -> pl.DataFrame:
    """Group one subset by (year, country) into long-format rows.

    Args:
        df: The already-filtered subset to count.
        country_col: Which canonical column holds the country for this
            metric (``state_unoosa`` or ``country_celestrak``).
        country_source: Vocabulary tag emitted in ``country_source``.
        metric: Metric name emitted in ``metric``.

    Returns:
        Long-format DataFrame matching ORBIT_GAP_SCHEMA.
    """
    assert country_col in df.columns, f"missing country column: {country_col}"
    assert metric in ORBIT_GAP_METRICS, f"unknown metric: {metric}"

    grouped = (
        df.group_by("_year", country_col)
        .len()
        .rename({"_year": "year", country_col: "country", "len": "value"})
    )
    return grouped.select(
        pl.col("year").cast(pl.Int32()),
        pl.col("country").cast(pl.String()),
        pl.lit(country_source, dtype=pl.String()).alias("country_source"),
        pl.lit(metric, dtype=pl.String()).alias("metric"),
        pl.col("value").cast(pl.Int64()),
    )


def _validate_input(canonical: pl.DataFrame) -> None:
    """Validate the canonical input at entry (Power of 10, Rule 7)."""
    if not isinstance(canonical, pl.DataFrame):
        raise TypeError(f"canonical must be a polars DataFrame, got {type(canonical).__name__}")
    missing = _REQUIRED_COLUMNS - set(canonical.columns)
    if missing:
        raise ValueError(f"canonical missing required columns: {sorted(missing)}")
