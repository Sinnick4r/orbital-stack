"""Unit tests for orbital.analysis.orbit_gap.

These exercise the registration-gap computation against synthetic
canonical rows covering matched/unmatched, registered/unregistered,
payload/debris, and missing-date cases. No I/O, no network.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import polars as pl
import pytest

from orbital.analysis.orbit_gap import (
    ORBIT_GAP_METRICS,
    ORBIT_GAP_SCHEMA,
    compute_orbit_gap,
)

# ===== Fixtures =====


def _canonical_row(**overrides: Any) -> dict[str, Any]:
    """A baseline canonical row; override fields per test.

    Defaults represent a matched, registered US payload launched 2023.
    Only the columns orbit_gap reads are included; the real canonical
    has more, but orbit_gap validates only its required subset.
    """
    base: dict[str, Any] = {
        "match_source": "cospar",
        "un_registered": True,
        "object_type_celestrak": "PAY",
        "state_unoosa": "USA",
        "country_celestrak": "US",
        "launch_date_unoosa": date(2023, 1, 1),
        "launch_date_celestrak": date(2023, 1, 1),
    }
    base.update(overrides)
    return base


def _build(rows: list[dict[str, Any]]) -> pl.DataFrame:
    schema = {
        "match_source": pl.String(),
        "un_registered": pl.Boolean(),
        "object_type_celestrak": pl.String(),
        "state_unoosa": pl.String(),
        "country_celestrak": pl.String(),
        "launch_date_unoosa": pl.Date(),
        "launch_date_celestrak": pl.Date(),
    }
    return pl.DataFrame(rows, schema=schema)


def _value(result: pl.DataFrame, *, metric: str, country: str, year: int) -> int | None:
    """Pull a single metric value, or None if the cell is absent."""
    cell = result.filter(
        (pl.col("metric") == metric) & (pl.col("country") == country) & (pl.col("year") == year)
    )
    return int(cell["value"][0]) if cell.height else None


# ===== Output shape and contract =====


class TestOutputContract:
    def test_output_has_exact_schema(self) -> None:
        result = compute_orbit_gap(_build([_canonical_row()]))
        assert set(result.columns) == set(ORBIT_GAP_SCHEMA)

    def test_empty_input_returns_empty_with_schema(self) -> None:
        empty = _build([])
        result = compute_orbit_gap(empty)
        assert result.height == 0
        assert set(result.columns) == set(ORBIT_GAP_SCHEMA)

    def test_all_metric_names_are_known(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(un_registered=True),
                    _canonical_row(un_registered=False),
                    _canonical_row(
                        match_source="unmatched_celestrak",
                        un_registered=None,
                        state_unoosa=None,
                        launch_date_unoosa=None,
                    ),
                ]
            )
        )
        emitted = set(result["metric"].unique().to_list())
        assert emitted <= set(ORBIT_GAP_METRICS)


# ===== gap_strict =====


class TestGapStrict:
    def test_unregistered_matched_counts_as_gap_strict(self) -> None:
        result = compute_orbit_gap(_build([_canonical_row(un_registered=False)]))
        assert _value(result, metric="gap_strict", country="USA", year=2023) == 1

    def test_registered_matched_does_not_count_as_gap_strict(self) -> None:
        result = compute_orbit_gap(_build([_canonical_row(un_registered=True)]))
        assert _value(result, metric="gap_strict", country="USA", year=2023) is None

    def test_gap_strict_uses_unoosa_country_vocabulary(self) -> None:
        result = compute_orbit_gap(_build([_canonical_row(un_registered=False)]))
        row = result.filter(pl.col("metric") == "gap_strict")
        assert row["country_source"][0] == "unoosa"
        assert row["country"][0] == "USA"  # not "US"

    def test_unmatched_unoosa_not_in_gap_strict(self) -> None:
        """gap_strict is only objects in BOTH sources."""
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        match_source="unmatched_unoosa",
                        un_registered=False,
                        country_celestrak=None,
                        object_type_celestrak=None,
                        launch_date_celestrak=None,
                    )
                ]
            )
        )
        assert _value(result, metric="gap_strict", country="USA", year=2023) is None


# ===== gap_wide =====


class TestGapWide:
    def test_unmatched_payload_counts_as_gap_wide(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        match_source="unmatched_celestrak",
                        un_registered=None,
                        state_unoosa=None,
                        launch_date_unoosa=None,
                    )
                ]
            )
        )
        assert _value(result, metric="gap_wide", country="US", year=2023) == 1

    def test_debris_excluded_from_gap_wide(self) -> None:
        """The whole point of object_type: debris is not a gap."""
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        match_source="unmatched_celestrak",
                        un_registered=None,
                        object_type_celestrak="DEB",
                        state_unoosa=None,
                        launch_date_unoosa=None,
                    )
                ]
            )
        )
        assert _value(result, metric="gap_wide", country="US", year=2023) is None

    def test_rocket_body_excluded_from_gap_wide(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        match_source="unmatched_celestrak",
                        un_registered=None,
                        object_type_celestrak="R/B",
                        state_unoosa=None,
                        launch_date_unoosa=None,
                    )
                ]
            )
        )
        assert _value(result, metric="gap_wide", country="US", year=2023) is None

    def test_gap_wide_uses_celestrak_country_vocabulary(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        match_source="unmatched_celestrak",
                        un_registered=None,
                        state_unoosa=None,
                        country_celestrak="PRC",
                        launch_date_unoosa=None,
                    )
                ]
            )
        )
        row = result.filter(pl.col("metric") == "gap_wide")
        assert row["country_source"][0] == "celestrak"
        assert row["country"][0] == "PRC"


# ===== denominators =====


class TestDenominators:
    def test_n_registered_counts_registered_matched(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(un_registered=True),
                    _canonical_row(un_registered=True),
                ]
            )
        )
        assert _value(result, metric="n_registered", country="USA", year=2023) == 2

    def test_n_payloads_counts_all_payloads_matched_and_unmatched(self) -> None:
        """Denominator includes matched payloads plus unmatched ones."""
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(),  # matched payload US 2023
                    _canonical_row(
                        match_source="unmatched_celestrak",
                        un_registered=None,
                        state_unoosa=None,
                        launch_date_unoosa=None,
                    ),  # unmatched payload US 2023
                ]
            )
        )
        assert _value(result, metric="n_payloads_celestrak", country="US", year=2023) == 2

    def test_n_payloads_excludes_debris(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(object_type_celestrak="DEB"),
                ]
            )
        )
        assert _value(result, metric="n_payloads_celestrak", country="US", year=2023) is None


# ===== year handling =====


class TestYearHandling:
    def test_year_from_unoosa_when_present(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        un_registered=False,
                        launch_date_unoosa=date(2019, 5, 1),
                        launch_date_celestrak=date(2021, 5, 1),
                    )
                ]
            )
        )
        # Coalesce prefers UNOOSA: 2019, not 2021.
        assert _value(result, metric="gap_strict", country="USA", year=2019) == 1
        assert _value(result, metric="gap_strict", country="USA", year=2021) is None

    def test_year_falls_back_to_celestrak(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        match_source="unmatched_celestrak",
                        un_registered=None,
                        state_unoosa=None,
                        launch_date_unoosa=None,
                        launch_date_celestrak=date(2022, 3, 1),
                    )
                ]
            )
        )
        assert _value(result, metric="gap_wide", country="US", year=2022) == 1

    def test_row_with_no_launch_date_dropped(self) -> None:
        result = compute_orbit_gap(
            _build(
                [
                    _canonical_row(
                        un_registered=False,
                        launch_date_unoosa=None,
                        launch_date_celestrak=None,
                    )
                ]
            )
        )
        assert result.filter(pl.col("year").is_null()).height == 0
        # And nothing else slipped through either.
        assert result.height == 0


# ===== input validation =====


class TestInputValidation:
    def test_rejects_non_dataframe(self) -> None:
        with pytest.raises(TypeError, match="must be a polars DataFrame"):
            compute_orbit_gap([{"a": 1}])  # type: ignore[arg-type]

    def test_rejects_missing_required_column(self) -> None:
        bad = pl.DataFrame({"match_source": ["cospar"]})
        with pytest.raises(ValueError, match="missing required columns"):
            compute_orbit_gap(bad)


# ===== integration-ish: a small mixed snapshot =====


def test_mixed_snapshot_produces_expected_cells() -> None:
    """A small but realistic mix exercises all four metrics together."""
    rows = [
        _canonical_row(un_registered=True),  # n_registered USA 2023
        _canonical_row(un_registered=False),  # gap_strict USA 2023
        _canonical_row(  # gap_wide + n_payloads US 2023
            match_source="unmatched_celestrak",
            un_registered=None,
            state_unoosa=None,
            launch_date_unoosa=None,
        ),
        _canonical_row(  # debris, counts nowhere
            match_source="unmatched_celestrak",
            un_registered=None,
            object_type_celestrak="DEB",
            state_unoosa=None,
            launch_date_unoosa=None,
        ),
    ]
    result = compute_orbit_gap(_build(rows))

    assert _value(result, metric="n_registered", country="USA", year=2023) == 1
    assert _value(result, metric="gap_strict", country="USA", year=2023) == 1
    assert _value(result, metric="gap_wide", country="US", year=2023) == 1
    # n_payloads = both matched payloads (registered + unregistered)
    # plus the unmatched payload = 3. Debris is not a payload.
    assert _value(result, metric="n_payloads_celestrak", country="US", year=2023) == 3
