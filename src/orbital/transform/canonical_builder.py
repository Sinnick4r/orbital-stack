"""Transform the matcher's output into the canonical schema shape.

This module is the bridge between
``orbital.transform.matching.match_unoosa_to_celestrak`` (which emits a
DataFrame whose columns reflect the upstream sources' raw shapes) and
the canonical schema declared in
``configs/canonical_schema.v1.yaml``. It does no I/O and no matching
itself; it is a pure shape-and-fill transformation.

Responsibilities:

    1.  Resolve ``cospar_id``: the matcher emits the UNOOSA-side
        cospar for matched and unmatched_unoosa rows; for
        unmatched_celestrak rows we lift it from ``OBJECT_ID``.
    2.  Resolve ``norad_cat_id`` from Celestrak's NORAD_CAT_ID for
        Celestrak-side rows.
    3.  Compute ``orbit_regime_canonical`` from MEAN_MOTION and
        ECCENTRICITY using the deterministic rules in ADR-012.
    4.  Drop the four reserved columns to null
        (``orbit_regime_confidence``, ``function_canonical``,
        ``function_canonical_confidence``).
    5.  Add the audit column ``snapshot_date``.
    6.  Reorder columns to match ``CANONICAL_COLUMN_ORDER``.

References:
    - ADR-009: canonical schema shape.
    - ADR-012: orbit regime classifier rules.
    - ``orbital.quality.canonical_schemas``: validation target.
"""

from __future__ import annotations

from datetime import date
from typing import Final, Literal

import polars as pl
import structlog

from orbital.quality.canonical_schemas import (
    CANONICAL_COLUMN_ORDER,
    CANONICAL_POLARS_SCHEMA,
)

__all__ = [
    "build_canonical",
    "classify_orbit_regime",
]


# --------------------------------------------------------------------------- #
# Module-level constants                                                       #
# --------------------------------------------------------------------------- #

# Orbit regime classifier thresholds per ADR-012.
# These are tuned against empirical observation of Celestrak's
# active feed (notebooks/exploration/celestrak_discovery.ipynb).
_LEO_MEAN_MOTION_FLOOR: Final[float] = 11.25
_MEO_MEAN_MOTION_FLOOR: Final[float] = 1.5
_GEO_MEAN_MOTION_RANGE: Final[tuple[float, float]] = (0.97, 1.03)
_GEO_ECCENTRICITY_CEILING: Final[float] = 0.05
_MEO_ECCENTRICITY_CEILING: Final[float] = 0.25
_HEO_ECCENTRICITY_FLOOR: Final[float] = 0.25

_log = structlog.get_logger(__name__)


# --------------------------------------------------------------------------- #
# Public functions                                                             #
# --------------------------------------------------------------------------- #


def classify_orbit_regime(
    mean_motion: float | None,
    eccentricity: float | None,
) -> Literal["LEO", "MEO", "GEO", "HEO", "unknown"] | None:
    """Classify an orbit by mean motion and eccentricity.

    Implements the rules from ADR-012:

        mean_motion > 11.25                          -> LEO
        1.5 < mean_motion <= 11.25 and ecc < 0.25    -> MEO
        0.97 <= mean_motion <= 1.03 and ecc < 0.05   -> GEO
        eccentricity >= 0.25                         -> HEO
        else                                         -> unknown

    Args:
        mean_motion: Revolutions per day, or None.
        eccentricity: Orbit eccentricity in [0, 1), or None.

    Returns:
        One of ``"LEO" | "MEO" | "GEO" | "HEO" | "unknown"``, or
        ``None`` if either input is null.
    """
    if mean_motion is None or eccentricity is None:
        return None
    if mean_motion > _LEO_MEAN_MOTION_FLOOR:
        return "LEO"
    geo_low, geo_high = _GEO_MEAN_MOTION_RANGE
    if geo_low <= mean_motion <= geo_high and eccentricity < _GEO_ECCENTRICITY_CEILING:
        return "GEO"
    if (
        _MEO_MEAN_MOTION_FLOOR < mean_motion <= _LEO_MEAN_MOTION_FLOOR
        and eccentricity < _MEO_ECCENTRICITY_CEILING
    ):
        return "MEO"
    if eccentricity >= _HEO_ECCENTRICITY_FLOOR:
        return "HEO"
    return "unknown"


def build_canonical(
    matched_df: pl.DataFrame,
    *,
    snapshot_date: date,
) -> pl.DataFrame:
    """Transform the matcher's output into the canonical schema shape.

    Args:
        matched_df: Output of
            ``orbital.transform.matching.match_unoosa_to_celestrak``.
        snapshot_date: Date stamp applied to every row.

    Returns:
        DataFrame with exactly the columns declared in
        ``CANONICAL_COLUMN_ORDER``, dtypes per
        ``CANONICAL_POLARS_SCHEMA``, ready to pass to
        ``validate_canonical``.

    Raises:
        ValueError: If ``matched_df`` is missing columns the matcher
            should always produce, or if ``snapshot_date`` is not a
            ``date``.
    """
    _validate_inputs(matched_df, snapshot_date=snapshot_date)

    if matched_df.height == 0:
        _log.warning("canonical_builder_empty_input", snapshot_date=str(snapshot_date))
        return pl.DataFrame(schema=CANONICAL_POLARS_SCHEMA)

    initial_rows: int = matched_df.height
    _log.info(
        "canonical_builder_start",
        rows=initial_rows,
        snapshot_date=str(snapshot_date),
    )

    # Resolve cospar_id: from UNOOSA side when present, else from
    # Celestrak's OBJECT_ID.
    work = matched_df.with_columns(
        pl.coalesce("cospar_id", "OBJECT_ID").alias("cospar_id_resolved")
    )

    # Compute orbit_regime_canonical from MEAN_MOTION and ECCENTRICITY.
    # Polars' map_elements is the cleanest way to apply the function
    # row-wise; the function itself is cheap so the overhead is fine.
    work = work.with_columns(
        pl.struct(["MEAN_MOTION", "ECCENTRICITY"])
        .map_elements(
            lambda s: classify_orbit_regime(s["MEAN_MOTION"], s["ECCENTRICITY"]),
            return_dtype=pl.String(),
        )
        .alias("orbit_regime_canonical_computed"),
    )

    # Compute unoosa_designator_flag per ADR-014. The flag describes
    # the UNOOSA-side designator; rows whose UNOOSA side is absent
    # (unmatched_celestrak) get null. The "shared" detection uses
    # group counts on the UNOOSA-side cospar_id (the matcher's left
    # join preserved this column where applicable). See ADR-014.
    work = _add_unoosa_designator_flag(work)

    # Now project to the canonical column set with explicit dtypes.
    canonical = work.select(
        pl.col("cospar_id_resolved").alias("cospar_id").cast(pl.String()),
        pl.col("NORAD_CAT_ID").alias("norad_cat_id").cast(pl.Int64()),
        pl.col("name_unoosa").cast(pl.String()),
        pl.col("OBJECT_NAME_satcat").alias("object_name_celestrak").cast(pl.String()),
        pl.col("OBJECT_TYPE").alias("object_type_celestrak").cast(pl.String()),
        pl.col("state_unoosa").cast(pl.String()),
        pl.col("OWNER").alias("country_celestrak").cast(pl.String()),
        pl.col("launch_date_unoosa").cast(pl.Date()),
        pl.col("LAUNCH_DATE").alias("launch_date_celestrak").cast(pl.Date()),
        pl.col("status").cast(pl.String()),
        pl.col("date_of_decay").cast(pl.Date()),
        pl.col("un_registered").cast(pl.Boolean()),
        pl.col("registration_documents").cast(pl.String()),
        pl.col("function").cast(pl.String()),
        pl.col("MEAN_MOTION").alias("mean_motion").cast(pl.Float64()),
        pl.col("ECCENTRICITY").alias("eccentricity").cast(pl.Float64()),
        pl.col("orbit_regime_canonical_computed").alias("orbit_regime_canonical").cast(pl.String()),
        pl.lit(None, dtype=pl.Float64()).alias("orbit_regime_confidence"),
        pl.col("match_source").cast(pl.String()),
        pl.col("match_score").cast(pl.Float64()),
        pl.col("match_confidence").cast(pl.String()),
        pl.col("source_presence").cast(pl.String()),
        pl.lit(None, dtype=pl.String()).alias("function_canonical"),
        pl.lit(None, dtype=pl.Float64()).alias("function_canonical_confidence"),
        pl.col("unoosa_designator_flag").cast(pl.String()),
        pl.lit(snapshot_date, dtype=pl.Date()).alias("snapshot_date"),
    )

    # Reorder explicitly to CANONICAL_COLUMN_ORDER. The select above
    # already emits in the right order, but reorder is cheap and acts
    # as a defensive check: if someone reorders the select expressions
    # by accident, the output still ships in canonical order.
    canonical = canonical.select(list(CANONICAL_COLUMN_ORDER))

    assert canonical.height == initial_rows, (
        f"row count drifted: {initial_rows} -> {canonical.height}"
    )
    assert list(canonical.columns) == list(CANONICAL_COLUMN_ORDER), (
        "column order does not match CANONICAL_COLUMN_ORDER after build"
    )

    _log.info(
        "canonical_builder_complete",
        rows=canonical.height,
        snapshot_date=str(snapshot_date),
    )
    return canonical


# --------------------------------------------------------------------------- #
# Internal helpers                                                             #
# --------------------------------------------------------------------------- #


def _validate_inputs(matched_df: pl.DataFrame, *, snapshot_date: date) -> None:
    """Pre-flight validation per Power of 10 rule 7."""
    assert isinstance(matched_df, pl.DataFrame), (
        f"matched_df must be pl.DataFrame, got {type(matched_df).__name__}"
    )
    if not isinstance(snapshot_date, date):
        raise TypeError(
            f"snapshot_date must be a datetime.date, got {type(snapshot_date).__name__}"
        )

    # The matcher always produces these columns; if any is missing
    # something is upstream-wrong rather than a builder bug.
    required: set[str] = {
        "cospar_id",
        "OBJECT_ID",
        "NORAD_CAT_ID",
        "name_unoosa",
        "OBJECT_NAME_satcat",
        "OBJECT_TYPE",
        "state_unoosa",
        "OWNER",
        "launch_date_unoosa",
        "LAUNCH_DATE",
        "MEAN_MOTION",
        "ECCENTRICITY",
        "match_source",
        "match_score",
        "match_confidence",
        "source_presence",
    }
    if matched_df.height > 0:
        missing = required - set(matched_df.columns)
        if missing:
            raise ValueError(f"matched_df missing required columns: {sorted(missing)}")


def _add_unoosa_designator_flag(work: pl.DataFrame) -> pl.DataFrame:
    """Add `unoosa_designator_flag` column per ADR-014.

    Computes the flag from the UNOOSA-side `cospar_id` already in the
    matcher's output:

        - "asterisk" if the designator ends with '*'.
        - "shared" if the designator (without asterisk) appears in
          more than one UNOOSA row in this snapshot. This re-derives
          the matcher's own routing decision but in the builder so
          the flag is part of the canonical contract regardless of
          how matching evolves.
        - null otherwise, including for rows whose UNOOSA side is
          absent (unmatched_celestrak).

    The matcher already filters cospar_id to null on unmatched_celestrak
    rows by virtue of how the diagonal concat works, so the asterisk
    and shared checks below both produce null for those rows.

    Args:
        work: The builder's working DataFrame, after cospar_id
            resolution but before the final select.

    Returns:
        Same DataFrame with one extra column, `unoosa_designator_flag`,
        typed as nullable str.
    """
    assert isinstance(work, pl.DataFrame), f"work must be pl.DataFrame, got {type(work).__name__}"

    # First compute group counts on the UNOOSA-side cospar_id. Nulls
    # are not counted toward duplicates by Polars' group_by, which is
    # exactly what we want.
    duplicated_designators: list[str] = (
        work.filter(pl.col("cospar_id").is_not_null())
        .group_by("cospar_id")
        .len()
        .filter(pl.col("len") > 1)
        .select("cospar_id")
        .to_series()
        .to_list()
    )

    # Build the flag column. Order of checks: asterisk first (the
    # explicit UNOOSA marker takes precedence over the shared count),
    # then shared, then null.
    return work.with_columns(
        pl.when(pl.col("cospar_id").is_null())
        .then(pl.lit(None, dtype=pl.String()))
        .when(pl.col("cospar_id").str.ends_with("*"))
        .then(pl.lit("asterisk"))
        .when(pl.col("cospar_id").is_in(duplicated_designators))
        .then(pl.lit("shared"))
        .otherwise(pl.lit(None, dtype=pl.String()))
        .alias("unoosa_designator_flag")
    )
