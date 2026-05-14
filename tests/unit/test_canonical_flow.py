"""Unit tests for ``pipelines.flows.canonical_flow``.

Two layers of testing:

    A.  Orchestration: mock all ingest functions and verify the flow
        coordinates them correctly (call order, already_current
        handling, output paths, status reporting).

    B.  Integrated: pass synthetic small DataFrames through the real
        pipeline (no network) and confirm the canonical output is
        valid and well-shaped.

Production-scale validation (against the real 68k SATCAT catalog +
real UNOOSA) is deferred to a contract test post-v0.5.0.
"""

from __future__ import annotations

from datetime import date
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import polars as pl
import pytest
from pipelines.flows.canonical_flow import (
    CanonicalFlowResult,
    run_canonical_flow,
)

from orbital.ingest.celestrak import GpFetchResult, SatcatFetchResult
from orbital.quality.canonical_schemas import (
    CANONICAL_COLUMN_ORDER,
    validate_canonical,
)

# ===== Fixtures: synthetic DataFrames =====


def _make_unoosa_df(rows: list[dict[str, Any]]) -> pl.DataFrame:
    """Build a UNOOSA frame with the raw column titles the scraper emits.

    The flow's _normalize_unoosa_columns renames these to snake_case;
    by producing the raw titles here, the tests exercise that rename
    step exactly as production does.
    """
    schema: dict[str, pl.DataType] = {
        "International Designator": pl.String(),
        "National Designator": pl.String(),
        "Name of Space Object": pl.String(),
        "State of Registry": pl.String(),
        "Date of Launch": pl.Date(),
        "Status": pl.String(),
        "Date of Decay": pl.Date(),
        "UN Registered": pl.Boolean(),
        "Registration Documents": pl.String(),
        "Function": pl.String(),
        "Remarks": pl.String(),
        "External website": pl.String(),
    }
    return pl.DataFrame(rows, schema=schema)


def _make_gp_df(rows: list[dict[str, Any]]) -> pl.DataFrame:
    schema: dict[str, pl.DataType] = {
        "OBJECT_NAME": pl.String(),
        "OBJECT_ID": pl.String(),
        "EPOCH": pl.String(),
        "MEAN_MOTION": pl.Float64(),
        "ECCENTRICITY": pl.Float64(),
        "INCLINATION": pl.Float64(),
        "RA_OF_ASC_NODE": pl.Float64(),
        "ARG_OF_PERICENTER": pl.Float64(),
        "MEAN_ANOMALY": pl.Float64(),
        "EPHEMERIS_TYPE": pl.Int64(),
        "CLASSIFICATION_TYPE": pl.String(),
        "NORAD_CAT_ID": pl.Int64(),
        "ELEMENT_SET_NO": pl.Int64(),
        "REV_AT_EPOCH": pl.Int64(),
        "BSTAR": pl.Float64(),
        "MEAN_MOTION_DOT": pl.Float64(),
        "MEAN_MOTION_DDOT": pl.Float64(),
    }
    return pl.DataFrame(rows, schema=schema)


def _make_satcat_df(rows: list[dict[str, Any]]) -> pl.DataFrame:
    schema: dict[str, pl.DataType] = {
        "OBJECT_NAME": pl.String(),
        "OBJECT_ID": pl.String(),
        "NORAD_CAT_ID": pl.Int64(),
        "OBJECT_TYPE": pl.String(),
        "OPS_STATUS_CODE": pl.String(),
        "OWNER": pl.String(),
        "LAUNCH_DATE": pl.Date(),
        "LAUNCH_SITE": pl.String(),
        "DECAY_DATE": pl.Date(),
        "PERIOD": pl.Float64(),
        "INCLINATION": pl.Float64(),
        "APOGEE": pl.Int64(),
        "PERIGEE": pl.Int64(),
        "RCS": pl.Float64(),
        "DATA_STATUS_CODE": pl.String(),
        "ORBIT_CENTER": pl.String(),
        "ORBIT_TYPE": pl.String(),
    }
    return pl.DataFrame(rows, schema=schema)


def _gp_row_iss() -> dict[str, Any]:
    return {
        "OBJECT_NAME": "ISS (ZARYA)",
        "OBJECT_ID": "1998-067A",
        "EPOCH": "2026-04-25T08:00:00.000000",
        "MEAN_MOTION": 15.5,
        "ECCENTRICITY": 0.0006,
        "INCLINATION": 51.64,
        "RA_OF_ASC_NODE": 290.0,
        "ARG_OF_PERICENTER": 67.0,
        "MEAN_ANOMALY": 293.0,
        "EPHEMERIS_TYPE": 0,
        "CLASSIFICATION_TYPE": "U",
        "NORAD_CAT_ID": 25544,
        "ELEMENT_SET_NO": 9999,
        "REV_AT_EPOCH": 46000,
        "BSTAR": 0.00012,
        "MEAN_MOTION_DOT": 2.0e-06,
        "MEAN_MOTION_DDOT": 0.0,
    }


def _satcat_row_iss() -> dict[str, Any]:
    return {
        "OBJECT_NAME": "ISS (ZARYA)",
        "OBJECT_ID": "1998-067A",
        "NORAD_CAT_ID": 25544,
        "OBJECT_TYPE": "PAY",
        "OPS_STATUS_CODE": "+",
        "OWNER": "ISS",
        "LAUNCH_DATE": date(1998, 11, 20),
        "LAUNCH_SITE": "TYMSC",
        "DECAY_DATE": None,
        "PERIOD": 92.9,
        "INCLINATION": 51.64,
        "APOGEE": 423,
        "PERIGEE": 416,
        "RCS": 399.0,
        "DATA_STATUS_CODE": None,
        "ORBIT_CENTER": "EA",
        "ORBIT_TYPE": "ORB",
    }


def _satcat_row_debris() -> dict[str, Any]:
    return {
        "OBJECT_NAME": "DEBRIS PIECE",
        "OBJECT_ID": "1965-100A",
        "NORAD_CAT_ID": 99999,
        "OBJECT_TYPE": "DEB",
        "OPS_STATUS_CODE": "D",
        "OWNER": "USA",
        "LAUNCH_DATE": date(1965, 6, 1),
        "LAUNCH_SITE": "AFETR",
        "DECAY_DATE": date(1990, 1, 1),
        "PERIOD": 0.0,
        "INCLINATION": 0.0,
        "APOGEE": 0,
        "PERIGEE": 0,
        "RCS": None,
        "DATA_STATUS_CODE": None,
        "ORBIT_CENTER": "EA",
        "ORBIT_TYPE": "IMP",
    }


def _unoosa_row_iss() -> dict[str, Any]:
    return {
        "International Designator": "1998-067A",
        "National Designator": "1998-067-RU",
        "Name of Space Object": "ISS",
        "State of Registry": "RUS",
        "Date of Launch": date(1998, 11, 20),
        "Status": "active",
        "Date of Decay": None,
        "UN Registered": True,
        "Registration Documents": "ST/SG/SER.E/1000",
        "Function": "habitat",
        "Remarks": "",
        "External website": "",
    }


def _unoosa_row_old() -> dict[str, Any]:
    """An UNOOSA row that won't match anything in Celestrak."""
    return {
        "International Designator": "1962-OBSCURE A",
        "National Designator": "1962-OBS-US",
        "Name of Space Object": "OLD SAT",
        "State of Registry": "USA",
        "Date of Launch": date(1962, 5, 1),
        "Status": "decayed",
        "Date of Decay": date(1965, 1, 1),
        "UN Registered": True,
        "Registration Documents": "early-doc",
        "Function": "research",
        "Remarks": "",
        "External website": "",
    }


# ===== Fixture: data_root and mock fetchers =====


@pytest.fixture
def data_root(tmp_path: Path) -> Path:
    """A throwaway data directory under tmp_path for each test."""
    root = tmp_path / "data"
    root.mkdir()
    return root


def _make_gp_fetcher(df: pl.DataFrame) -> Any:
    """Return a callable that mimics fetch_gp_catalog with a fresh result."""

    def _fetcher() -> GpFetchResult:
        return GpFetchResult(
            status="fresh_snapshot",
            dataframe=df,
            rows_fetched=df.height,
            celestrak_message="",
        )

    return _fetcher


def _make_satcat_fetcher(df: pl.DataFrame) -> Any:
    def _fetcher() -> SatcatFetchResult:
        return SatcatFetchResult(
            status="fresh_snapshot",
            dataframe=df,
            rows_fetched=df.height,
            celestrak_message="",
        )

    return _fetcher


# ===== Group A: orchestration (mocked) =====


class TestOrchestration:
    """Verify the flow calls the right things in the right order."""

    def test_calls_each_fetcher_exactly_once(self, data_root: Path) -> None:
        scrape = MagicMock(return_value=_make_unoosa_df([_unoosa_row_iss()]))
        fetch_gp = MagicMock(
            return_value=GpFetchResult(
                status="fresh_snapshot",
                dataframe=_make_gp_df([_gp_row_iss()]),
                rows_fetched=1,
                celestrak_message="",
            )
        )
        fetch_satcat = MagicMock(
            return_value=SatcatFetchResult(
                status="fresh_snapshot",
                dataframe=_make_satcat_df([_satcat_row_iss()]),
                rows_fetched=1,
                celestrak_message="",
            )
        )
        run_canonical_flow(
            snapshot_date=date(2026, 4, 25),
            data_root=data_root,
            scrape_unoosa=scrape,
            fetch_gp=fetch_gp,
            fetch_satcat=fetch_satcat,
        )
        assert scrape.call_count == 1
        assert fetch_gp.call_count == 1
        assert fetch_satcat.call_count == 1


class TestAlreadyCurrentHandling:
    """ADR-011 happy-path: 'already_current' loads previous snapshot."""

    def test_first_run_with_already_current_raises(self, data_root: Path) -> None:
        """No cached snapshot exists yet -> RuntimeError, not silent failure."""
        scrape = MagicMock(return_value=_make_unoosa_df([_unoosa_row_iss()]))
        fetch_gp_stale = MagicMock(
            return_value=GpFetchResult(
                status="already_current",
                dataframe=None,
                rows_fetched=0,
                celestrak_message="GP data has not updated since ...",
            )
        )
        fetch_satcat_fresh = MagicMock(
            return_value=SatcatFetchResult(
                status="fresh_snapshot",
                dataframe=_make_satcat_df([_satcat_row_iss()]),
                rows_fetched=1,
                celestrak_message="",
            )
        )
        with pytest.raises(RuntimeError, match="no cached snapshot"):
            run_canonical_flow(
                snapshot_date=date(2026, 4, 25),
                data_root=data_root,
                scrape_unoosa=scrape,
                fetch_gp=fetch_gp_stale,
                fetch_satcat=fetch_satcat_fresh,
            )

    def test_subsequent_run_with_already_current_uses_cache(
        self, data_root: Path
    ) -> None:
        """Run 1 produces fresh snapshots; run 2 with already_current
        from GP must succeed by reading the cached GP from run 1."""
        # Run 1: both fresh
        run_canonical_flow(
            snapshot_date=date(2026, 4, 24),
            data_root=data_root,
            scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_iss()]),
            fetch_gp=_make_gp_fetcher(_make_gp_df([_gp_row_iss()])),
            fetch_satcat=_make_satcat_fetcher(_make_satcat_df([_satcat_row_iss()])),
        )

        # Run 2: GP already_current; should use the cached one from run 1
        result = run_canonical_flow(
            snapshot_date=date(2026, 4, 25),
            data_root=data_root,
            scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_iss()]),
            fetch_gp=lambda: GpFetchResult(
                status="already_current",
                dataframe=None,
                rows_fetched=0,
                celestrak_message="GP data has not updated since 2026-04-24",
            ),
            fetch_satcat=_make_satcat_fetcher(_make_satcat_df([_satcat_row_iss()])),
        )
        assert result.celestrak_gp_status == "already_current"
        assert result.celestrak_gp_rows == 1  # from cache
        assert result.canonical_rows == 1  # ISS still matched


# ===== Group B: integrated synthetic =====


class TestIntegratedSynthetic:
    """Push small synthetic frames through the real pipeline."""

    def test_iss_match_produces_valid_canonical(self, data_root: Path) -> None:
        result = run_canonical_flow(
            snapshot_date=date(2026, 4, 25),
            data_root=data_root,
            scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_iss()]),
            fetch_gp=_make_gp_fetcher(_make_gp_df([_gp_row_iss()])),
            fetch_satcat=_make_satcat_fetcher(_make_satcat_df([_satcat_row_iss()])),
        )
        assert isinstance(result, CanonicalFlowResult)
        assert result.canonical_rows == 1
        assert result.matched_summary.get("cospar") == 1

        # The canonical parquet exists and validates.
        canonical_path = result.output_paths["canonical"]
        assert canonical_path.exists()
        canonical = pl.read_parquet(canonical_path)
        assert list(canonical.columns) == list(CANONICAL_COLUMN_ORDER)
        validate_canonical(canonical)

    def test_unmatched_unoosa_appears_in_canonical(self, data_root: Path) -> None:
        """An UNOOSA row with no Celestrak counterpart still gets published."""
        result = run_canonical_flow(
            snapshot_date=date(2026, 4, 25),
            data_root=data_root,
            scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_old()]),
            fetch_gp=_make_gp_fetcher(_make_gp_df([_gp_row_iss()])),
            fetch_satcat=_make_satcat_fetcher(_make_satcat_df([_satcat_row_iss()])),
        )
        assert result.canonical_rows == 2  # 1 unmatched_unoosa + 1 unmatched_celestrak

        canonical = pl.read_parquet(result.output_paths["canonical"])
        sources = sorted(canonical["match_source"].to_list())
        assert "unmatched_unoosa" in sources
        assert "unmatched_celestrak" in sources

    def test_debris_in_satcat_published_as_unmatched_celestrak(
        self, data_root: Path
    ) -> None:
        """SATCAT has decayed debris; UNOOSA doesn't know about it -> unmatched_celestrak."""
        result = run_canonical_flow(
            snapshot_date=date(2026, 4, 25),
            data_root=data_root,
            scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_iss()]),
            fetch_gp=_make_gp_fetcher(_make_gp_df([_gp_row_iss()])),
            fetch_satcat=_make_satcat_fetcher(
                _make_satcat_df([_satcat_row_iss(), _satcat_row_debris()])
            ),
        )
        assert result.canonical_rows == 2

        canonical = pl.read_parquet(result.output_paths["canonical"])
        debris_row = canonical.filter(pl.col("cospar_id") == "1965-100A")
        assert debris_row.height == 1
        assert debris_row["match_source"][0] == "unmatched_celestrak"
        assert debris_row["source_presence"][0] == "celestrak_only"
        # Debris row comes from SATCAT only (no GP match), so MEAN_MOTION
        # and ECCENTRICITY are null in the joined frame -> regime is null,
        # not "unknown" (which requires non-null inputs falling outside
        # the rules).
        assert debris_row["orbit_regime_canonical"][0] is None

    def test_all_four_outputs_written(self, data_root: Path) -> None:
        """Every flow run writes 4 parquets: 3 raw + 1 canonical."""
        result = run_canonical_flow(
            snapshot_date=date(2026, 4, 25),
            data_root=data_root,
            scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_iss()]),
            fetch_gp=_make_gp_fetcher(_make_gp_df([_gp_row_iss()])),
            fetch_satcat=_make_satcat_fetcher(_make_satcat_df([_satcat_row_iss()])),
        )
        for source in ["unoosa", "celestrak_gp", "celestrak_satcat", "canonical"]:
            assert source in result.output_paths
            assert result.output_paths[source].exists()
            assert result.output_paths[source].stat().st_size > 0


# ===== Input validation =====


class TestInputValidation:
    def test_rejects_non_date_snapshot(self, data_root: Path) -> None:
        with pytest.raises(TypeError, match="snapshot_date must be"):
            run_canonical_flow(
                snapshot_date="2026-04-25",  # type: ignore[arg-type]
                data_root=data_root,
                scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_iss()]),
                fetch_gp=_make_gp_fetcher(_make_gp_df([_gp_row_iss()])),
                fetch_satcat=_make_satcat_fetcher(_make_satcat_df([_satcat_row_iss()])),
            )

    def test_rejects_missing_data_root(self, tmp_path: Path) -> None:
        ghost = tmp_path / "does-not-exist"
        with pytest.raises(ValueError, match="does not exist"):
            run_canonical_flow(
                snapshot_date=date(2026, 4, 25),
                data_root=ghost,
                scrape_unoosa=lambda: _make_unoosa_df([_unoosa_row_iss()]),
                fetch_gp=_make_gp_fetcher(_make_gp_df([_gp_row_iss()])),
                fetch_satcat=_make_satcat_fetcher(_make_satcat_df([_satcat_row_iss()])),
            )
