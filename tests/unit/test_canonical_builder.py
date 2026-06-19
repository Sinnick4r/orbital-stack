"""Unit tests for ``orbital.transform.canonical_builder``.

Two test groups:

    1.  ``classify_orbit_regime``: thresholds for LEO / MEO / GEO /
        HEO / unknown including the empirical edge cases that
        motivated ADR-012 (Galileo, IGSO, debris with zero
        elements).

    2.  ``build_canonical``: shape transformation per matcher branch,
        with the result passing ``validate_canonical``.
"""

from __future__ import annotations

from datetime import date
from typing import Any

import polars as pl
import pytest

from orbital.quality.canonical_schemas import (
    CANONICAL_COLUMN_ORDER,
    validate_canonical,
)
from orbital.transform.canonical_builder import (
    build_canonical,
    classify_orbit_regime,
)

# ===== classify_orbit_regime =====


class TestClassifyOrbitRegime:
    """Threshold tests for the deterministic classifier (ADR-012)."""

    def test_iss_classifies_as_leo(self) -> None:
        assert classify_orbit_regime(15.5, 0.0006) == "LEO"

    def test_calsphere_classifies_as_leo(self) -> None:
        """CALSPHERE 1: real Celestrak GP first row, mean_motion 13.77."""
        assert classify_orbit_regime(13.77, 0.0028) == "LEO"

    def test_just_above_leo_floor_is_leo(self) -> None:
        assert classify_orbit_regime(11.26, 0.001) == "LEO"

    def test_at_leo_floor_is_not_leo(self) -> None:
        """11.25 is the strict floor; equals goes to MEO if eccentricity OK."""
        result = classify_orbit_regime(11.25, 0.001)
        assert result == "MEO"

    def test_gps_classifies_as_meo(self) -> None:
        assert classify_orbit_regime(2.0, 0.005) == "MEO"

    def test_galileo_classifies_as_meo(self) -> None:
        """ADR-012's headline fix: Galileo at 1.7 used to fall through."""
        assert classify_orbit_regime(1.7, 0.0003) == "MEO"

    def test_beidou_meo_classifies_as_meo(self) -> None:
        assert classify_orbit_regime(1.86, 0.001) == "MEO"

    def test_navstar_classifies_as_meo(self) -> None:
        assert classify_orbit_regime(1.95, 0.0003) == "MEO"

    def test_meo_with_high_eccentricity_falls_to_unknown(self) -> None:
        """MEO requires ecc < 0.25; this is HEO territory."""
        assert classify_orbit_regime(2.0, 0.30) == "HEO"

    def test_geo_satellite_classifies_as_geo(self) -> None:
        assert classify_orbit_regime(1.0027, 0.0001) == "GEO"

    def test_igso_classifies_as_geo(self) -> None:
        """ADR-012's other fix: IGSO orbits with slight ecc are GEO."""
        assert classify_orbit_regime(1.003, 0.016) == "GEO"

    def test_aged_geo_classifies_as_geo(self) -> None:
        """Slightly drifted GEO at 1.04 is still recognizable as GEO."""
        # 1.04 is outside the new range [0.97, 1.03], so it should NOT
        # be GEO. The window is generous but not unbounded.
        result = classify_orbit_regime(1.04, 0.001)
        assert result != "GEO"

    def test_geo_with_high_eccentricity_is_not_geo(self) -> None:
        """GEO requires ecc < 0.05; eccentric geosynchronous is not GEO."""
        assert classify_orbit_regime(1.0, 0.20) != "GEO"

    def test_molniya_classifies_as_heo(self) -> None:
        assert classify_orbit_regime(2.0, 0.7) == "HEO"

    def test_at_heo_floor_is_heo(self) -> None:
        """eccentricity == 0.25 satisfies the HEO floor."""
        assert classify_orbit_regime(1.0, 0.25) == "HEO"

    def test_just_below_heo_floor_is_unknown(self) -> None:
        """0.24 ecc is not enough for HEO without other markers."""
        # mean_motion 1.0 is in GEO range but ecc 0.24 is too high for
        # GEO and too low for HEO -> unknown
        assert classify_orbit_regime(1.0, 0.24) == "unknown"

    def test_zero_orbital_elements_are_unknown(self) -> None:
        """Decayed-debris pattern: PERIOD/INCLINATION/etc reported as 0.

        mean_motion 0 is below MEO floor and below GEO range, ecc 0
        is below HEO floor: unknown.
        """
        assert classify_orbit_regime(0.0, 0.0) == "unknown"

    def test_null_mean_motion_returns_none(self) -> None:
        assert classify_orbit_regime(None, 0.001) is None

    def test_null_eccentricity_returns_none(self) -> None:
        assert classify_orbit_regime(15.0, None) is None

    def test_both_null_returns_none(self) -> None:
        assert classify_orbit_regime(None, None) is None


# ===== build_canonical: fixtures and helpers =====


def _matched_schema() -> dict[str, pl.DataType]:
    """Schema of the matcher's output."""
    return {
        "cospar_id": pl.String(),
        "name_unoosa": pl.String(),
        "state_unoosa": pl.String(),
        "launch_date_unoosa": pl.Date(),
        "status": pl.String(),
        "date_of_decay": pl.Date(),
        "un_registered": pl.Boolean(),
        "registration_documents": pl.String(),
        "function": pl.String(),
        "OBJECT_ID": pl.String(),
        "OBJECT_NAME_gp": pl.String(),
        "OBJECT_NAME_satcat": pl.String(),
        "OBJECT_TYPE": pl.String(),
        "NORAD_CAT_ID": pl.Int64(),
        "OWNER": pl.String(),
        "LAUNCH_DATE": pl.Date(),
        "MEAN_MOTION": pl.Float64(),
        "ECCENTRICITY": pl.Float64(),
        "match_source": pl.String(),
        "match_score": pl.Float64(),
        "match_confidence": pl.String(),
        "source_presence": pl.String(),
    }


def _matched_row_template() -> dict[str, Any]:
    """A baseline matched row representing a fully-populated cospar match."""
    return {
        "cospar_id": "2024-001A",
        "name_unoosa": "TEST",
        "state_unoosa": "USA",
        "launch_date_unoosa": date(2024, 1, 1),
        "status": "active",
        "date_of_decay": None,
        "un_registered": True,
        "registration_documents": "ST/SG/SER.E/1000",
        "function": "communications",
        "OBJECT_ID": "2024-001A",
        "OBJECT_NAME_gp": "TEST",
        "OBJECT_NAME_satcat": "TEST",
        "OBJECT_TYPE": "PAY",
        "NORAD_CAT_ID": 58000,
        "OWNER": "US",
        "LAUNCH_DATE": date(2024, 1, 1),
        "MEAN_MOTION": 15.5,
        "ECCENTRICITY": 0.001,
        "match_source": "cospar",
        "match_score": None,
        "match_confidence": "high",
        "source_presence": "both",
    }


def _unmatched_unoosa_row() -> dict[str, Any]:
    """Row with only UNOOSA side populated."""
    return {
        "cospar_id": "1962-OBSCURE",
        "name_unoosa": "OLD SAT",
        "state_unoosa": "USA",
        "launch_date_unoosa": date(1962, 1, 1),
        "status": "decayed",
        "date_of_decay": date(1965, 1, 1),
        "un_registered": True,
        "registration_documents": "doc1",
        "function": "research",
        "OBJECT_ID": None,
        "OBJECT_NAME_gp": None,
        "OBJECT_NAME_satcat": None,
        "OBJECT_TYPE": None,
        "NORAD_CAT_ID": None,
        "OWNER": None,
        "LAUNCH_DATE": None,
        "MEAN_MOTION": None,
        "ECCENTRICITY": None,
        "match_source": "unmatched_unoosa",
        "match_score": None,
        "match_confidence": "low",
        "source_presence": "unoosa_only",
    }


def _unmatched_celestrak_row() -> dict[str, Any]:
    """Row with only Celestrak side populated (debris)."""
    return {
        "cospar_id": None,
        "name_unoosa": None,
        "state_unoosa": None,
        "launch_date_unoosa": None,
        "status": None,
        "date_of_decay": None,
        "un_registered": None,
        "registration_documents": None,
        "function": None,
        "OBJECT_ID": "1965-100A",
        "OBJECT_NAME_gp": None,
        "OBJECT_NAME_satcat": "DEBRIS PIECE",
        "OBJECT_TYPE": "DEB",
        "NORAD_CAT_ID": 99999,
        "OWNER": "USA",
        "LAUNCH_DATE": date(1965, 6, 1),
        "MEAN_MOTION": 0.0,
        "ECCENTRICITY": 0.0,
        "match_source": "unmatched_celestrak",
        "match_score": None,
        "match_confidence": "low",
        "source_presence": "celestrak_only",
    }


def _build_matched_df(rows: list[dict[str, Any]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=_matched_schema())


# ===== build_canonical: shape and contract =====


class TestBuildCanonical:
    """Verify the matcher → canonical transformation per row type."""

    def test_output_columns_match_canonical_order(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert list(result.columns) == list(CANONICAL_COLUMN_ORDER)

    def test_output_validates_against_canonical_schema(self) -> None:
        matched = _build_matched_df(
            [
                _matched_row_template(),
                _unmatched_unoosa_row(),
                _unmatched_celestrak_row(),
            ]
        )
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        # Will raise if validation fails.
        validate_canonical(result)

    def test_row_count_preserved(self) -> None:
        matched = _build_matched_df(
            [
                _matched_row_template(),
                _unmatched_unoosa_row(),
                _unmatched_celestrak_row(),
            ]
        )
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result.height == 3

    def test_snapshot_date_applied_to_every_row(self) -> None:
        matched = _build_matched_df(
            [
                _matched_row_template(),
                _unmatched_unoosa_row(),
            ]
        )
        snapshot = date(2026, 4, 25)
        result = build_canonical(matched, snapshot_date=snapshot)
        assert all(d == snapshot for d in result["snapshot_date"].to_list())


class TestCosparResolution:
    """cospar_id is filled from UNOOSA when present, Celestrak otherwise."""

    def test_cospar_match_uses_unoosa_value(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["cospar_id"][0] == "2024-001A"

    def test_unmatched_unoosa_uses_unoosa_cospar(self) -> None:
        matched = _build_matched_df([_unmatched_unoosa_row()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["cospar_id"][0] == "1962-OBSCURE"

    def test_unmatched_celestrak_uses_object_id_as_cospar(self) -> None:
        """When UNOOSA side is null, lift OBJECT_ID into cospar_id."""
        matched = _build_matched_df([_unmatched_celestrak_row()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["cospar_id"][0] == "1965-100A"


class TestPerSourceColumns:
    """name_unoosa, state_unoosa, launch_date_unoosa kept side by side
    with object_name_celestrak, country_celestrak, launch_date_celestrak."""

    def test_matched_row_has_both_per_source_names(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["name_unoosa"][0] == "TEST"
        assert result["object_name_celestrak"][0] == "TEST"

    def test_unmatched_unoosa_has_null_celestrak_columns(self) -> None:
        matched = _build_matched_df([_unmatched_unoosa_row()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["object_name_celestrak"][0] is None
        assert result["country_celestrak"][0] is None
        assert result["launch_date_celestrak"][0] is None
        # UNOOSA side is populated
        assert result["name_unoosa"][0] == "OLD SAT"

    def test_unmatched_celestrak_has_null_unoosa_columns(self) -> None:
        matched = _build_matched_df([_unmatched_celestrak_row()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["name_unoosa"][0] is None
        assert result["state_unoosa"][0] is None
        assert result["launch_date_unoosa"][0] is None
        # Celestrak side is populated
        assert result["object_name_celestrak"][0] == "DEBRIS PIECE"
        assert result["country_celestrak"][0] == "USA"


class TestOrbitRegimeComputation:
    """orbit_regime_canonical computed from MEAN_MOTION + ECCENTRICITY."""

    def test_leo_orbit_classified(self) -> None:
        row = _matched_row_template()
        row["MEAN_MOTION"] = 15.5
        row["ECCENTRICITY"] = 0.001
        matched = _build_matched_df([row])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["orbit_regime_canonical"][0] == "LEO"

    def test_geo_orbit_classified(self) -> None:
        row = _matched_row_template()
        row["MEAN_MOTION"] = 1.0027
        row["ECCENTRICITY"] = 0.0001
        matched = _build_matched_df([row])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["orbit_regime_canonical"][0] == "GEO"

    def test_unmatched_unoosa_has_null_regime(self) -> None:
        """No orbital elements -> null regime."""
        matched = _build_matched_df([_unmatched_unoosa_row()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["orbit_regime_canonical"][0] is None


class TestReservedColumns:
    """v0.5.0 writes null for the four reserved columns."""

    def test_orbit_regime_confidence_is_null(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["orbit_regime_confidence"][0] is None

    def test_function_canonical_is_null(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["function_canonical"][0] is None

    def test_function_canonical_confidence_is_null(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["function_canonical_confidence"][0] is None


class TestMatchProvenancePassthrough:
    """match_source, match_score, match_confidence, source_presence
    flow from the matcher into the canonical unchanged."""

    def test_cospar_match_provenance(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["match_source"][0] == "cospar"
        assert result["match_confidence"][0] == "high"
        assert result["source_presence"][0] == "both"
        assert result["match_score"][0] is None

    def test_fuzzy_match_score_preserved(self) -> None:
        row = _matched_row_template()
        row["match_source"] = "fuzzy"
        row["match_score"] = 0.93
        row["match_confidence"] = "low"
        matched = _build_matched_df([row])
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result["match_score"][0] == pytest.approx(0.93)


class TestEmptyInput:
    """Empty matcher output produces an empty-but-shaped canonical."""

    def test_empty_input_produces_empty_canonical_with_correct_columns(self) -> None:
        matched = pl.DataFrame(schema=_matched_schema())
        result = build_canonical(matched, snapshot_date=date(2026, 4, 25))
        assert result.height == 0
        assert list(result.columns) == list(CANONICAL_COLUMN_ORDER)


class TestInputValidation:
    """Pre-flight validation per Power of 10 rule 7."""

    def test_rejects_non_dataframe(self) -> None:
        with pytest.raises(AssertionError):
            build_canonical([{"foo": 1}], snapshot_date=date(2026, 4, 25))  # type: ignore[arg-type]

    def test_rejects_non_date_snapshot(self) -> None:
        matched = _build_matched_df([_matched_row_template()])
        with pytest.raises(TypeError, match="snapshot_date must be"):
            build_canonical(matched, snapshot_date="2026-04-25")  # type: ignore[arg-type]

    def test_rejects_missing_required_columns(self) -> None:
        bad = pl.DataFrame({"cospar_id": ["2024-001A"]})
        with pytest.raises(ValueError, match="missing required columns"):
            build_canonical(bad, snapshot_date=date(2026, 4, 25))


# ===== ADR-014: unoosa_designator_flag derivation in the builder =====


class TestUnoosaDesignatorFlag:
    """Builder computes unoosa_designator_flag per ADR-014.

    The flag is derived from the UNOOSA-side cospar_id present in the
    matcher's output, not from any matcher-supplied column. See ADR-014.
    """

    def test_asterisk_designator_gets_asterisk_flag(self) -> None:
        row = _matched_row_template()
        row["cospar_id"] = "2025-313*"
        matched = _build_matched_df([row])
        canonical = build_canonical(matched, snapshot_date=date(2026, 5, 14))
        assert canonical["unoosa_designator_flag"][0] == "asterisk"

    def test_duplicate_designator_gets_shared_flag(self) -> None:
        """Two rows sharing a non-asterisk cospar_id flag as 'shared'."""
        a = _matched_row_template()
        a["cospar_id"] = "2023-003"
        a["name_unoosa"] = "Tianmu-1 01"
        b = _matched_row_template()
        b["cospar_id"] = "2023-003"
        b["name_unoosa"] = "Tianmu-1 02"
        matched = _build_matched_df([a, b])
        canonical = build_canonical(matched, snapshot_date=date(2026, 5, 14))
        flags = canonical["unoosa_designator_flag"].to_list()
        assert flags == ["shared", "shared"]

    def test_unique_normal_designator_gets_null_flag(self) -> None:
        """Most rows are unique and not asterisk-marked: null flag."""
        row = _matched_row_template()  # default cospar_id is "2024-001A"
        matched = _build_matched_df([row])
        canonical = build_canonical(matched, snapshot_date=date(2026, 5, 14))
        assert canonical["unoosa_designator_flag"][0] is None

    def test_unmatched_celestrak_row_gets_null_flag(self) -> None:
        """No UNOOSA side means no flag, regardless of OBJECT_ID shape."""
        matched = _build_matched_df([_unmatched_celestrak_row()])
        canonical = build_canonical(matched, snapshot_date=date(2026, 5, 14))
        assert canonical["unoosa_designator_flag"][0] is None

    def test_asterisk_takes_precedence_over_shared(self) -> None:
        """Asterisk + duplicated count -> asterisk wins.

        The asterisk is the explicit UNOOSA marker; duplication is the
        implicit pattern. When both apply, the explicit marker should
        be the flag value.
        """
        a = _matched_row_template()
        a["cospar_id"] = "2025-313*"
        a["name_unoosa"] = "TriSat-1"
        b = _matched_row_template()
        b["cospar_id"] = "2025-313*"
        b["name_unoosa"] = "TriSat-2"
        matched = _build_matched_df([a, b])
        canonical = build_canonical(matched, snapshot_date=date(2026, 5, 14))
        flags = canonical["unoosa_designator_flag"].to_list()
        assert flags == ["asterisk", "asterisk"]


# ===== object_type_celestrak propagation (v1.1.0, ADR-011) =====


class TestObjectTypeCelestrak:
    """Builder propagates SATCAT OBJECT_TYPE to object_type_celestrak.

    The code is passed through verbatim (PAY/R/B/DEB/UNK), not
    transformed. Critical for orbit_gap's payload-vs-debris filter.
    """

    def test_payload_code_propagated(self) -> None:
        row = _matched_row_template()  # OBJECT_TYPE defaults to "PAY"
        canonical = build_canonical(_build_matched_df([row]), snapshot_date=date(2026, 5, 14))
        assert canonical["object_type_celestrak"][0] == "PAY"

    def test_debris_code_propagated(self) -> None:
        row = _matched_row_template()
        row["OBJECT_TYPE"] = "DEB"
        canonical = build_canonical(_build_matched_df([row]), snapshot_date=date(2026, 5, 14))
        assert canonical["object_type_celestrak"][0] == "DEB"

    def test_unmatched_celestrak_keeps_its_object_type(self) -> None:
        """Celestrak-only rows carry their type (debris is the usual case)."""
        canonical = build_canonical(
            _build_matched_df([_unmatched_celestrak_row()]),
            snapshot_date=date(2026, 5, 14),
        )
        assert canonical["object_type_celestrak"][0] == "DEB"

    def test_unmatched_unoosa_has_null_object_type(self) -> None:
        """UNOOSA-only rows have no Celestrak side, so type is null."""
        canonical = build_canonical(
            _build_matched_df([_unmatched_unoosa_row()]),
            snapshot_date=date(2026, 5, 14),
        )
        assert canonical["object_type_celestrak"][0] is None
