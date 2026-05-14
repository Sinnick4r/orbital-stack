"""Unit tests for ``orbital.transform.celestrak_join``.

Verifies the join contract:
    -   Row count equals SATCAT row count (left join semantics).
    -   GP-only objects (rows with NORAD_CAT_ID present in GP but not
        SATCAT) cannot exist by precondition; we test the inverse.
    -   SATCAT-only rows have GP columns null after join.
    -   OBJECT_ID is collapsed to a single column with SATCAT's value.
    -   OBJECT_NAME is kept per-source with suffixes.
    -   OBJECT_ID mismatches are tolerated (SATCAT wins) and logged.
    -   Required column / empty input validation works.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from orbital.transform.celestrak_join import (
    GP_COLUMN_SUFFIX,
    SATCAT_COLUMN_SUFFIX,
    join_celestrak_sources,
)

# --------------------------------------------------------------------------- #
# Fixtures                                                                     #
# --------------------------------------------------------------------------- #


def _make_gp_df(rows: list[dict[str, object]]) -> pl.DataFrame:
    """Build a minimal GP DataFrame with the columns the join cares about."""
    schema = {
        "OBJECT_NAME": pl.String(),
        "OBJECT_ID": pl.String(),
        "NORAD_CAT_ID": pl.Int64(),
        "MEAN_MOTION": pl.Float64(),
        "ECCENTRICITY": pl.Float64(),
    }
    return pl.DataFrame(rows, schema=schema)


def _make_satcat_df(rows: list[dict[str, object]]) -> pl.DataFrame:
    """Build a minimal SATCAT DataFrame with the columns the join cares about."""
    schema = {
        "OBJECT_NAME": pl.String(),
        "OBJECT_ID": pl.String(),
        "NORAD_CAT_ID": pl.Int64(),
        "OBJECT_TYPE": pl.String(),
        "OWNER": pl.String(),
        "LAUNCH_DATE": pl.Date(),
        "DECAY_DATE": pl.Date(),
    }
    return pl.DataFrame(rows, schema=schema)


def _gp_row(
    norad: int,
    name: str = "TEST",
    object_id: str = "2024-001A",
    mean_motion: float = 15.5,
) -> dict[str, object]:
    return {
        "OBJECT_NAME": name,
        "OBJECT_ID": object_id,
        "NORAD_CAT_ID": norad,
        "MEAN_MOTION": mean_motion,
        "ECCENTRICITY": 0.001,
    }


def _satcat_row(
    norad: int,
    name: str = "TEST",
    object_id: str = "2024-001A",
    obj_type: str = "PAY",
    decay: date | None = None,
) -> dict[str, object]:
    return {
        "OBJECT_NAME": name,
        "OBJECT_ID": object_id,
        "NORAD_CAT_ID": norad,
        "OBJECT_TYPE": obj_type,
        "OWNER": "US",
        "LAUNCH_DATE": date(2024, 1, 1),
        "DECAY_DATE": decay,
    }


# --------------------------------------------------------------------------- #
# Happy path                                                                   #
# --------------------------------------------------------------------------- #


def test_join_preserves_satcat_row_count() -> None:
    """Output row count must equal SATCAT input row count (left join)."""
    gp = _make_gp_df([_gp_row(58000)])
    satcat = _make_satcat_df(
        [
            _satcat_row(58000),
            _satcat_row(58001),
            _satcat_row(58002),
        ]
    )
    result = join_celestrak_sources(gp, satcat)
    assert result.height == 3


def test_satcat_only_rows_have_null_gp_columns() -> None:
    """SATCAT entries without a GP match get GP columns as null."""
    gp = _make_gp_df([_gp_row(58000)])
    satcat = _make_satcat_df(
        [
            _satcat_row(58000, name="ACTIVE"),
            _satcat_row(58001, name="DECAYED", decay=date(2025, 6, 1)),
        ]
    )
    result = join_celestrak_sources(gp, satcat)

    # Active row has GP data
    active = result.filter(pl.col("NORAD_CAT_ID") == 58000)
    assert active["MEAN_MOTION"][0] is not None

    # Decayed row has null GP columns
    decayed = result.filter(pl.col("NORAD_CAT_ID") == 58001)
    assert decayed["MEAN_MOTION"][0] is None
    assert decayed[f"OBJECT_NAME{GP_COLUMN_SUFFIX}"][0] is None


def test_object_id_is_collapsed_to_single_column() -> None:
    """OBJECT_ID is unsuffixed in the output (SATCAT wins)."""
    gp = _make_gp_df([_gp_row(58000, object_id="2024-001A")])
    satcat = _make_satcat_df([_satcat_row(58000, object_id="2024-001A")])
    result = join_celestrak_sources(gp, satcat)

    assert "OBJECT_ID" in result.columns
    assert f"OBJECT_ID{GP_COLUMN_SUFFIX}" not in result.columns
    assert f"OBJECT_ID{SATCAT_COLUMN_SUFFIX}" not in result.columns


def test_object_name_is_kept_per_source_with_suffixes() -> None:
    """OBJECT_NAME survives as both OBJECT_NAME_gp and OBJECT_NAME_satcat."""
    gp = _make_gp_df([_gp_row(58000, name="STARLINK-30123")])
    satcat = _make_satcat_df([_satcat_row(58000, name="STARLINK-30123")])
    result = join_celestrak_sources(gp, satcat)

    assert f"OBJECT_NAME{GP_COLUMN_SUFFIX}" in result.columns
    assert f"OBJECT_NAME{SATCAT_COLUMN_SUFFIX}" in result.columns
    assert "OBJECT_NAME" not in result.columns


def test_object_name_can_differ_between_sources() -> None:
    """When GP and SATCAT disagree on OBJECT_NAME, both are preserved."""
    gp = _make_gp_df([_gp_row(58000, name="STARLINK-30123")])
    satcat = _make_satcat_df([_satcat_row(58000, name="STARLINK 30123")])
    result = join_celestrak_sources(gp, satcat)

    row = result.filter(pl.col("NORAD_CAT_ID") == 58000)
    assert row[f"OBJECT_NAME{GP_COLUMN_SUFFIX}"][0] == "STARLINK-30123"
    assert row[f"OBJECT_NAME{SATCAT_COLUMN_SUFFIX}"][0] == "STARLINK 30123"


# --------------------------------------------------------------------------- #
# OBJECT_ID mismatch handling                                                  #
# --------------------------------------------------------------------------- #


def test_object_id_mismatch_satcat_wins() -> None:
    """When GP and SATCAT disagree on OBJECT_ID, SATCAT's value is kept."""
    gp = _make_gp_df([_gp_row(58000, object_id="2024-001A")])
    satcat = _make_satcat_df([_satcat_row(58000, object_id="2024-001B")])
    result = join_celestrak_sources(gp, satcat)

    row = result.filter(pl.col("NORAD_CAT_ID") == 58000)
    assert row["OBJECT_ID"][0] == "2024-001B"


def test_no_mismatch_when_only_satcat_has_object_id() -> None:
    """SATCAT-only rows aren't flagged as mismatches (GP value is null)."""
    gp = _make_gp_df([_gp_row(58000)])
    satcat = _make_satcat_df(
        [
            _satcat_row(58000),
            _satcat_row(58001, object_id="1990-050A"),  # No GP counterpart
        ]
    )
    result = join_celestrak_sources(gp, satcat)
    assert result.height == 2
    # No exception, no special handling needed — left join nulls aren't
    # mismatches.


# --------------------------------------------------------------------------- #
# Realistic shape: subset relationship                                         #
# --------------------------------------------------------------------------- #


def test_realistic_gp_subset_of_satcat() -> None:
    """GP is empirically a subset of SATCAT; the join handles this naturally."""
    # 2 active (in GP), 3 decayed (SATCAT-only)
    gp = _make_gp_df([_gp_row(58000), _gp_row(58001)])
    satcat = _make_satcat_df(
        [
            _satcat_row(58000),  # active, has GP
            _satcat_row(58001),  # active, has GP
            _satcat_row(1, decay=date(1958, 1, 3)),  # Sputnik, decayed
            _satcat_row(2, decay=date(1957, 12, 1)),  # SL-1 R/B, decayed
            _satcat_row(900),  # CALSPHERE, active in SATCAT but not in this mini-GP
        ]
    )
    result = join_celestrak_sources(gp, satcat)

    assert result.height == 5

    rows_with_gp = result.filter(pl.col("MEAN_MOTION").is_not_null())
    assert rows_with_gp.height == 2

    rows_satcat_only = result.filter(pl.col("MEAN_MOTION").is_null())
    assert rows_satcat_only.height == 3


# --------------------------------------------------------------------------- #
# Error handling                                                               #
# --------------------------------------------------------------------------- #


def test_rejects_empty_gp() -> None:
    gp = _make_gp_df([])
    satcat = _make_satcat_df([_satcat_row(58000)])
    with pytest.raises(ValueError, match="gp_df is empty"):
        join_celestrak_sources(gp, satcat)


def test_rejects_empty_satcat() -> None:
    gp = _make_gp_df([_gp_row(58000)])
    satcat = _make_satcat_df([])
    with pytest.raises(ValueError, match="satcat_df is empty"):
        join_celestrak_sources(gp, satcat)


def test_rejects_gp_without_norad_cat_id() -> None:
    gp = pl.DataFrame({"OBJECT_NAME": ["TEST"], "OBJECT_ID": ["2024-001A"]})
    satcat = _make_satcat_df([_satcat_row(58000)])
    with pytest.raises(ValueError, match="missing required join key"):
        join_celestrak_sources(gp, satcat)


def test_rejects_satcat_without_norad_cat_id() -> None:
    gp = _make_gp_df([_gp_row(58000)])
    satcat = pl.DataFrame({"OBJECT_NAME": ["TEST"], "OBJECT_ID": ["2024-001A"]})
    with pytest.raises(ValueError, match="missing required join key"):
        join_celestrak_sources(gp, satcat)


def test_rejects_non_dataframe_gp() -> None:
    with pytest.raises(AssertionError):
        join_celestrak_sources([{"foo": 1}], _make_satcat_df([_satcat_row(58000)]))  # type: ignore[arg-type]


def test_rejects_non_dataframe_satcat() -> None:
    with pytest.raises(AssertionError):
        join_celestrak_sources(_make_gp_df([_gp_row(58000)]), [{"foo": 1}])  # type: ignore[arg-type]
