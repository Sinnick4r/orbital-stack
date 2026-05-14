"""Join Celestrak GP and SATCAT into a unified Celestrak DataFrame.

ADR-011 ingests Celestrak from two endpoints:

    - GP (General Perturbations): orbital state for currently
      tracked objects (~15k rows).
    - SATCAT (Satellite Catalog): identity metadata + history
      including decayed objects and debris (~68k rows).

This module joins them by ``NORAD_CAT_ID`` so the canonical flow can
treat Celestrak as a single source. The matcher in
``orbital.transform.matching`` consumes the joined frame.

Empirical observation (2026-04-25): every NORAD_CAT_ID present in GP
is also present in SATCAT — GP is effectively a subset of SATCAT
filtered to actively tracked objects. The join is therefore
SATCAT-driven (left side), with GP columns merged in for the rows
that have current orbital elements.

Public surface:

    join_celestrak_sources(gp_df, satcat_df) -> pl.DataFrame

References:
    - ADR-011: Celestrak two-endpoint split.
    - notebooks/exploration/satcat_discovery.ipynb: empirical join
      coverage analysis.
"""

from __future__ import annotations

from typing import Final

import polars as pl
import structlog

__all__ = [
    "GP_COLUMN_SUFFIX",
    "SATCAT_COLUMN_SUFFIX",
    "join_celestrak_sources",
]

# --------------------------------------------------------------------------- #
# Module-level constants                                                       #
# --------------------------------------------------------------------------- #

# The single column we use as the join key. Both feeds populate
# NORAD_CAT_ID at 100% (empirically confirmed 2026-04-25), and the 18th
# Space Defense Squadron uses it as the operational identity.
_JOIN_KEY: Final[str] = "NORAD_CAT_ID"

# Columns that exist in both feeds and get suffixed in the join output.
# OBJECT_ID is collapsed into a single column after mismatch detection
# (per ADR-011, SATCAT wins) so it is NOT in this set.
_OVERLAPPING_COLUMNS: Final[tuple[str, ...]] = ("OBJECT_NAME",)

# Suffixes applied to overlapping columns. Use SATCAT-side as the
# unsuffixed name implicitly via Polars' `suffix` parameter on the
# right-side DataFrame, which means the GP-side gets the suffix.
GP_COLUMN_SUFFIX: Final[str] = "_gp"
SATCAT_COLUMN_SUFFIX: Final[str] = "_satcat"

_log = structlog.get_logger(__name__)


# --------------------------------------------------------------------------- #
# Public entry point                                                           #
# --------------------------------------------------------------------------- #


def join_celestrak_sources(
    gp_df: pl.DataFrame,
    satcat_df: pl.DataFrame,
) -> pl.DataFrame:
    """Join GP and SATCAT into a single Celestrak DataFrame.

    Performs a left outer join from SATCAT to GP on ``NORAD_CAT_ID``.
    SATCAT is the left side because it is the broader catalog (every
    GP object exists in SATCAT, but not vice versa). Rows with no GP
    match retain their SATCAT data with GP-side columns null.

    Conflict resolution per ADR-011:

        - ``OBJECT_ID`` mismatch between the two feeds for the same
          NORAD_CAT_ID is logged at WARN with sample rows. SATCAT's
          value wins (preserved as the canonical ``OBJECT_ID``); the
          GP-side ``OBJECT_ID`` is discarded.
        - ``OBJECT_NAME`` is preserved per-source as
          ``OBJECT_NAME_gp`` and ``OBJECT_NAME_satcat`` because the
          two can legitimately differ across snapshots, and the
          matcher needs both to be available for fuzzy fallback.

    Column-naming rules in the output:

        - ``NORAD_CAT_ID`` and ``OBJECT_ID``: single columns, fused
          across sources.
        - ``OBJECT_NAME``: split into ``OBJECT_NAME_gp`` (nullable)
          and ``OBJECT_NAME_satcat``.
        - All other GP-only and SATCAT-only columns: kept under their
          original names.

    Args:
        gp_df: Validated GP DataFrame from
            ``orbital.ingest.celestrak.gp``.
        satcat_df: Validated SATCAT DataFrame from
            ``orbital.ingest.celestrak.satcat``.

    Returns:
        Joined DataFrame with one row per SATCAT entry. Row count
        equals ``satcat_df.height``. Column count equals
        ``len(GP cols) + len(SATCAT cols) - 2 + 1``: minus the two
        join-key/OBJECT_ID columns we collapse, plus one because
        OBJECT_NAME splits into two suffixed columns.

    Raises:
        ValueError: If either input DataFrame is missing
            ``NORAD_CAT_ID`` or is empty.
    """
    assert isinstance(gp_df, pl.DataFrame), (
        f"gp_df must be pl.DataFrame, got {type(gp_df).__name__}"
    )
    assert isinstance(satcat_df, pl.DataFrame), (
        f"satcat_df must be pl.DataFrame, got {type(satcat_df).__name__}"
    )
    if gp_df.height == 0:
        raise ValueError("gp_df is empty; nothing to join")
    if satcat_df.height == 0:
        raise ValueError("satcat_df is empty; nothing to join")
    if _JOIN_KEY not in gp_df.columns:
        raise ValueError(f"gp_df missing required join key: {_JOIN_KEY}")
    if _JOIN_KEY not in satcat_df.columns:
        raise ValueError(f"satcat_df missing required join key: {_JOIN_KEY}")

    initial_satcat_rows: int = satcat_df.height
    initial_gp_rows: int = gp_df.height

    _log.info(
        "celestrak_join_start",
        gp_rows=initial_gp_rows,
        satcat_rows=initial_satcat_rows,
    )

    # Polars' join applies suffix only to columns that overlap (other
    # than the join key). We make the suffix explicit by renaming the
    # GP side BEFORE the join — that way both OBJECT_NAME and OBJECT_ID
    # land with controlled names, and we have full visibility into
    # which columns came from where.
    gp_renamed = gp_df.rename(
        {col: f"{col}{GP_COLUMN_SUFFIX}" for col in _OVERLAPPING_COLUMNS}
    )
    satcat_renamed = satcat_df.rename(
        {col: f"{col}{SATCAT_COLUMN_SUFFIX}" for col in _OVERLAPPING_COLUMNS}
    )

    # OBJECT_ID exists in both feeds. We rename them to source-suffixed
    # names so the join doesn't collapse them silently, then resolve
    # the mismatch and pick SATCAT's value below.
    gp_renamed = gp_renamed.rename({"OBJECT_ID": f"OBJECT_ID{GP_COLUMN_SUFFIX}"})
    satcat_renamed = satcat_renamed.rename(
        {"OBJECT_ID": f"OBJECT_ID{SATCAT_COLUMN_SUFFIX}"}
    )

    joined = satcat_renamed.join(gp_renamed, on=_JOIN_KEY, how="left")

    _check_object_id_mismatch(joined)

    # Collapse OBJECT_ID into the canonical single column. SATCAT
    # always has a value (it's the left side and OBJECT_ID is
    # non-nullable in SATCAT); we just drop the GP column.
    joined = joined.with_columns(
        pl.col(f"OBJECT_ID{SATCAT_COLUMN_SUFFIX}").alias("OBJECT_ID")
    ).drop(f"OBJECT_ID{SATCAT_COLUMN_SUFFIX}", f"OBJECT_ID{GP_COLUMN_SUFFIX}")

    assert joined.height == initial_satcat_rows, (
        f"join changed row count: {initial_satcat_rows} -> {joined.height}"
    )
    assert "OBJECT_ID" in joined.columns, "OBJECT_ID was lost during join"
    assert _JOIN_KEY in joined.columns, f"{_JOIN_KEY} was lost during join"

    matched_rows: int = joined.filter(pl.col("MEAN_MOTION").is_not_null()).height

    _log.info(
        "celestrak_join_complete",
        output_rows=joined.height,
        rows_with_gp_data=matched_rows,
        rows_satcat_only=joined.height - matched_rows,
    )

    return joined


# --------------------------------------------------------------------------- #
# Internal helpers                                                             #
# --------------------------------------------------------------------------- #


def _check_object_id_mismatch(joined: pl.DataFrame) -> None:
    """Detect rows where GP and SATCAT disagree on OBJECT_ID.

    Per ADR-011 we tolerate this (SATCAT wins), but log a WARN with
    samples so an operator can investigate if the count is non-trivial.
    Empirically expected to be zero — both feeds derive from the same
    18 SDS upstream — but we check anyway.
    """
    gp_col: str = f"OBJECT_ID{GP_COLUMN_SUFFIX}"
    satcat_col: str = f"OBJECT_ID{SATCAT_COLUMN_SUFFIX}"

    # Mismatch only counts where GP actually has a value (left-join
    # nulls are not mismatches).
    mismatches = joined.filter(
        pl.col(gp_col).is_not_null() & (pl.col(gp_col) != pl.col(satcat_col))
    )

    if mismatches.height == 0:
        return

    sample_rows = (
        mismatches.select(
            pl.col("NORAD_CAT_ID"),
            pl.col(gp_col).alias("object_id_gp"),
            pl.col(satcat_col).alias("object_id_satcat"),
        )
        .head(5)
        .to_dicts()
    )

    _log.warning(
        "celestrak_object_id_mismatch",
        count=mismatches.height,
        samples=sample_rows,
        resolution="satcat_wins",
    )
