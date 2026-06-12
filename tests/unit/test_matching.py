"""Unit tests for ``orbital.transform.matching``.

Verifies each branch of the matcher hierarchy:

    1.  COSPAR exact match.
    2.  Name + date match (with date tolerance).
    3.  Fuzzy match (with threshold gate).
    4.  Unmatched UNOOSA, unmatched Celestrak.

Plus integrated scenarios mixing several branches.
"""

from __future__ import annotations

from datetime import date

import polars as pl
import pytest

from orbital.transform.matching import (
    DEFAULT_FUZZY_THRESHOLD,
    FUZZY_MEDIUM_CONFIDENCE_THRESHOLD,
    match_unoosa_to_celestrak,
)

# --------------------------------------------------------------------------- #
# Fixtures                                                                     #
# --------------------------------------------------------------------------- #


def _make_unoosa(rows: list[dict[str, object]]) -> pl.DataFrame:
    """Minimal UNOOSA frame with the columns the matcher requires."""
    schema: dict[str, pl.DataType] = {
        "cospar_id": pl.String(),
        "name_unoosa": pl.String(),
        "state_unoosa": pl.String(),
        "launch_date_unoosa": pl.Date(),
    }
    return pl.DataFrame(rows, schema=schema)


def _make_celestrak(rows: list[dict[str, object]]) -> pl.DataFrame:
    """Minimal Celestrak frame mimicking the join module's output."""
    schema: dict[str, pl.DataType] = {
        "OBJECT_ID": pl.String(),
        "OBJECT_NAME_gp": pl.String(),
        "OBJECT_NAME_satcat": pl.String(),
        "NORAD_CAT_ID": pl.Int64(),
        "LAUNCH_DATE": pl.Date(),
        "OWNER": pl.String(),
    }
    return pl.DataFrame(rows, schema=schema)


def _u_row(
    cospar: str,
    name: str = "TEST",
    state: str = "USA",
    launch: date | None = date(2024, 1, 1),
) -> dict[str, object]:
    return {
        "cospar_id": cospar,
        "name_unoosa": name,
        "state_unoosa": state,
        "launch_date_unoosa": launch,
    }


def _c_row(
    object_id: str,
    name_satcat: str = "TEST",
    name_gp: str | None = "TEST",
    norad: int = 1,
    launch: date | None = date(2024, 1, 1),
    owner: str = "US",
) -> dict[str, object]:
    return {
        "OBJECT_ID": object_id,
        "OBJECT_NAME_gp": name_gp,
        "OBJECT_NAME_satcat": name_satcat,
        "NORAD_CAT_ID": norad,
        "LAUNCH_DATE": launch,
        "OWNER": owner,
    }


# --------------------------------------------------------------------------- #
# Pass 1: COSPAR                                                               #
# --------------------------------------------------------------------------- #


def test_cospar_exact_match() -> None:
    unoosa = _make_unoosa([_u_row("2024-001A")])
    celestrak = _make_celestrak([_c_row("2024-001A")])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "cospar"
    assert result["match_confidence"][0] == "high"
    assert result["source_presence"][0] == "both"
    assert result["match_score"][0] is None


def test_cospar_match_takes_precedence_over_name() -> None:
    """A COSPAR match wins even if the names are completely different."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="ZARYA")])
    celestrak = _make_celestrak([_c_row("2024-001A", name_satcat="UNRELATED")])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "cospar"


# --------------------------------------------------------------------------- #
# Pass 2: name + date                                                          #
# --------------------------------------------------------------------------- #


def test_name_date_match_when_cospar_differs() -> None:
    """COSPAR mismatch but name and date match: use name_date pass."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="ISS", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak([_c_row("2024-999Z", name_satcat="ISS", launch=date(2024, 1, 1))])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "name_date"
    assert result["match_confidence"][0] == "medium"


def test_name_date_match_within_one_day_tolerance() -> None:
    """Date proximity within ±1 day is acceptable."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="ISS", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak([_c_row("2024-999Z", name_satcat="ISS", launch=date(2024, 1, 2))])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "name_date"


def test_name_date_match_normalizes_names() -> None:
    """The pass uses the normalizer: 'ISS (ZARYA)' equals 'iss'."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="ISS", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak(
        [_c_row("2024-999Z", name_satcat="ISS (ZARYA)", launch=date(2024, 1, 1))]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "name_date"


def test_name_date_skipped_when_dates_too_far() -> None:
    """A 2-day gap is outside tolerance; this pass declines."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="ISS", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak([_c_row("2024-999Z", name_satcat="ISS", launch=date(2024, 1, 4))])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    # Falls through to fuzzy (which will likely match on identical names)
    # and then unmatched if even that fails.
    assert result.height >= 1
    sources = result["match_source"].to_list()
    assert "name_date" not in sources


# --------------------------------------------------------------------------- #
# Pass 3: fuzzy                                                                #
# --------------------------------------------------------------------------- #


def test_fuzzy_match_above_threshold() -> None:
    """Almost-identical names with different dates match via fuzzy."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="STARLINK 30123", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak(
        [
            # Different cospar, very different date, very similar name
            _c_row("2024-999Z", name_satcat="STARLINK-30123", launch=date(2025, 6, 15))
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "fuzzy"
    assert result["match_score"][0] is not None
    assert result["match_score"][0] >= DEFAULT_FUZZY_THRESHOLD


def test_fuzzy_high_score_gets_medium_confidence() -> None:
    """Fuzzy score >= 0.95 is tagged 'medium' confidence."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="STARLINK 30123", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak(
        [_c_row("2024-999Z", name_satcat="STARLINK-30123", launch=date(2025, 6, 15))]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    score = result["match_score"][0]
    assert score is not None
    if score >= FUZZY_MEDIUM_CONFIDENCE_THRESHOLD:
        assert result["match_confidence"][0] == "medium"
    else:
        assert result["match_confidence"][0] == "low"


def test_fuzzy_below_threshold_is_unmatched() -> None:
    """When best fuzzy score < threshold, both rows go unmatched."""
    unoosa = _make_unoosa(
        [_u_row("2024-001A", name="ENTIRELY DIFFERENT NAME", launch=date(2024, 1, 1))]
    )
    celestrak = _make_celestrak(
        [_c_row("2024-999Z", name_satcat="UNRELATED", launch=date(2025, 6, 15))]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 2
    sources = sorted(result["match_source"].to_list())
    assert sources == ["unmatched_celestrak", "unmatched_unoosa"]


# --------------------------------------------------------------------------- #
# Unmatched                                                                    #
# --------------------------------------------------------------------------- #


def test_unmatched_unoosa_when_celestrak_empty_of_candidates() -> None:
    unoosa = _make_unoosa([_u_row("2024-001A", name="X")])
    celestrak = _make_celestrak([_c_row("9999-001Z", name_satcat="Y", launch=date(1990, 1, 1))])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    unoosa_row = result.filter(pl.col("match_source") == "unmatched_unoosa")
    assert unoosa_row.height == 1
    assert unoosa_row["source_presence"][0] == "unoosa_only"
    assert unoosa_row["match_confidence"][0] == "low"
    assert unoosa_row["match_score"][0] is None


def test_unmatched_celestrak_when_unoosa_empty_of_candidates() -> None:
    unoosa = _make_unoosa([_u_row("2024-001A", name="X")])
    celestrak = _make_celestrak([_c_row("9999-001Z", name_satcat="Y", launch=date(1990, 1, 1))])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    cel_row = result.filter(pl.col("match_source") == "unmatched_celestrak")
    assert cel_row.height == 1
    assert cel_row["source_presence"][0] == "celestrak_only"


# --------------------------------------------------------------------------- #
# Integrated scenarios                                                         #
# --------------------------------------------------------------------------- #


def test_each_pass_consumes_distinct_rows() -> None:
    """A 4-row scenario exercising cospar + name_date + fuzzy + unmatched."""
    unoosa = _make_unoosa(
        [
            _u_row("2024-001A", name="ISS", launch=date(2024, 1, 1)),  # cospar
            _u_row("2024-002A", name="HUBBLE", launch=date(2024, 2, 1)),  # name_date
            _u_row("2024-003A", name="STARLINK 30123", launch=date(2024, 3, 1)),  # fuzzy
            _u_row("2024-004A", name="OBSCURE PROBE", launch=date(2024, 4, 1)),  # unmatched
        ]
    )
    celestrak = _make_celestrak(
        [
            _c_row("2024-001A", name_satcat="ISS", launch=date(2024, 1, 1), norad=1),
            _c_row("2024-999Z", name_satcat="HUBBLE", launch=date(2024, 2, 1), norad=2),
            _c_row(
                "2024-888Z",
                name_satcat="STARLINK-30123",
                launch=date(2025, 6, 1),
                norad=3,
            ),
            _c_row(
                "2024-777Z",
                name_satcat="UNRELATED THING",
                launch=date(2025, 1, 1),
                norad=4,
            ),
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    sources = sorted(result["match_source"].to_list())
    # 3 matched + 1 unmatched_unoosa + 1 unmatched_celestrak = 5 rows
    assert result.height == 5
    assert "cospar" in sources
    assert "name_date" in sources
    assert "fuzzy" in sources
    assert "unmatched_unoosa" in sources
    assert "unmatched_celestrak" in sources


def test_single_unoosa_matches_only_one_celestrak_in_fuzzy() -> None:
    """An UNOOSA row consumes exactly one Celestrak row in fuzzy pass."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="STARLINK 30123", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak(
        [
            _c_row(
                "2024-999Z",
                name_satcat="STARLINK-30123",
                launch=date(2025, 6, 1),
                norad=1,
            ),
            _c_row(
                "2024-888Y",
                name_satcat="STARLINK-30124",
                launch=date(2025, 6, 1),
                norad=2,
            ),
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    fuzzy_matches = result.filter(pl.col("match_source") == "fuzzy")
    assert fuzzy_matches.height == 1


# --------------------------------------------------------------------------- #
# Empty inputs                                                                 #
# --------------------------------------------------------------------------- #


def test_empty_unoosa_only_celestrak_unmatched() -> None:
    unoosa = _make_unoosa([])
    celestrak = _make_celestrak([_c_row("2024-001A")])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "unmatched_celestrak"


def test_empty_celestrak_only_unoosa_unmatched() -> None:
    unoosa = _make_unoosa([_u_row("2024-001A")])
    celestrak = _make_celestrak([])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 1
    assert result["match_source"][0] == "unmatched_unoosa"


def test_both_empty_returns_empty() -> None:
    unoosa = _make_unoosa([])
    celestrak = _make_celestrak([])
    result = match_unoosa_to_celestrak(unoosa, celestrak)

    assert result.height == 0


# --------------------------------------------------------------------------- #
# Threshold customization                                                      #
# --------------------------------------------------------------------------- #


def test_custom_fuzzy_threshold() -> None:
    """A higher threshold rejects matches that the default would accept."""
    unoosa = _make_unoosa([_u_row("2024-001A", name="STARLINK 30123", launch=date(2024, 1, 1))])
    celestrak = _make_celestrak(
        [_c_row("2024-999Z", name_satcat="STARLINK-30124", launch=date(2025, 6, 1))]
    )

    # At default 0.90, this likely matches; at 0.99, it shouldn't.
    result_high = match_unoosa_to_celestrak(unoosa, celestrak, fuzzy_threshold=0.99)
    sources = sorted(result_high["match_source"].to_list())
    assert "fuzzy" not in sources
    assert "unmatched_unoosa" in sources


def test_invalid_fuzzy_threshold_rejected() -> None:
    unoosa = _make_unoosa([_u_row("2024-001A")])
    celestrak = _make_celestrak([_c_row("2024-001A")])

    with pytest.raises(ValueError, match="fuzzy_threshold"):
        match_unoosa_to_celestrak(unoosa, celestrak, fuzzy_threshold=1.5)
    with pytest.raises(ValueError, match="fuzzy_threshold"):
        match_unoosa_to_celestrak(unoosa, celestrak, fuzzy_threshold=-0.1)


# --------------------------------------------------------------------------- #
# Input validation                                                             #
# --------------------------------------------------------------------------- #


def test_rejects_unoosa_missing_required_column() -> None:
    unoosa = pl.DataFrame({"cospar_id": ["2024-001A"]})
    celestrak = _make_celestrak([_c_row("2024-001A")])
    with pytest.raises(ValueError, match="missing required columns"):
        match_unoosa_to_celestrak(unoosa, celestrak)


def test_rejects_celestrak_missing_required_column() -> None:
    unoosa = _make_unoosa([_u_row("2024-001A")])
    celestrak = pl.DataFrame({"OBJECT_ID": ["2024-001A"]})
    with pytest.raises(ValueError, match="missing required columns"):
        match_unoosa_to_celestrak(unoosa, celestrak)


def test_rejects_non_dataframe_inputs() -> None:
    unoosa = _make_unoosa([_u_row("2024-001A")])
    celestrak = _make_celestrak([_c_row("2024-001A")])
    with pytest.raises(AssertionError):
        match_unoosa_to_celestrak([{}], celestrak)  # type: ignore[arg-type]
    with pytest.raises(AssertionError):
        match_unoosa_to_celestrak(unoosa, [{}])  # type: ignore[arg-type]


# ===== ADR-014: shared designators routed around COSPAR exact =====


def test_asterisk_designator_does_not_match_via_cospar() -> None:
    """Per ADR-014, asterisk rows skip the COSPAR pass.

    They cannot match exactly anyway since Celestrak does not use
    asterisks in OBJECT_IDs, but the matcher must not produce N:1
    duplicates by trying to join them.
    """
    unoosa = _make_unoosa(
        [
            _u_row("2025-313*", name="TriSat-1"),
            _u_row("2025-313*", name="TriSat-2"),
        ]
    )
    celestrak = _make_celestrak(
        [
            _c_row("2025-313A", name_satcat="OBJECT A"),
            _c_row("2025-313B", name_satcat="OBJECT B"),
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)
    # Neither UNOOSA row can match anything (no name overlap with
    # Celestrak placeholders), so both should end up unmatched.
    sources = result["match_source"].to_list()
    assert sources.count("cospar") == 0, "asterisk rows must not match by COSPAR"
    assert sources.count("unmatched_unoosa") == 2
    # Celestrak rows remain unmatched too.
    assert sources.count("unmatched_celestrak") == 2


def test_asterisk_with_name_can_still_match_by_fuzzy() -> None:
    """Asterisk rows can still match via the fuzzy pass.

    If UNOOSA's name aligns with a Celestrak object name, the fuzzy
    pass should catch it even though COSPAR was skipped.
    """
    unoosa = _make_unoosa([_u_row("2025-313*", name="TriSat-1")])
    celestrak = _make_celestrak([_c_row("2025-313A", name_satcat="TriSat-1", name_gp="TriSat-1")])
    result = match_unoosa_to_celestrak(unoosa, celestrak)
    sources = result["match_source"].to_list()
    # Should match via name_date (same launch date) or fuzzy, but
    # never via cospar (because of the asterisk).
    assert sources.count("cospar") == 0
    assert sources.count("name_date") + sources.count("fuzzy") == 1


def test_shared_designator_without_asterisk_skips_cospar() -> None:
    """Per ADR-014, designators appearing in 2+ rows are also shared.

    `2023-003 x 3` (3 different Chinese sats sharing a designator)
    cannot match `2023-003A`, `2023-003B`, etc. via COSPAR exact.
    They must skip the COSPAR pass to avoid N:1 duplicates.
    """
    unoosa = _make_unoosa(
        [
            _u_row("2023-003", name="Tianmu-1 01"),
            _u_row("2023-003", name="Tianmu-1 02"),
            _u_row("2023-003", name="VSAT-01"),
        ]
    )
    celestrak = _make_celestrak(
        [
            _c_row("2023-003A", name_satcat="OBJECT A"),
            _c_row("2023-003B", name_satcat="OBJECT B"),
            _c_row("2023-003C", name_satcat="OBJECT C"),
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)
    sources = result["match_source"].to_list()
    assert sources.count("cospar") == 0, "shared designators must not match by COSPAR"
    # All 3 UNOOSA rows accounted for as unmatched (no name overlap
    # with placeholder Celestrak names).
    assert sources.count("unmatched_unoosa") == 3


def test_shared_designator_with_matching_name_matches_via_name_date() -> None:
    """Shared designator + good name => match via name+date pass."""
    unoosa = _make_unoosa(
        [
            _u_row("2022-080B", name="MT CUBE-2", launch=date(2022, 7, 13)),
            _u_row("2022-080B", name="GREENCUBE", launch=date(2022, 7, 13)),
        ]
    )
    celestrak = _make_celestrak(
        [
            _c_row(
                "2022-080B",
                name_satcat="MT CUBE-2",
                name_gp="MT CUBE-2",
                launch=date(2022, 7, 13),
            ),
            _c_row(
                "2022-080E",
                name_satcat="GREENCUBE",
                name_gp="GREENCUBE",
                launch=date(2022, 7, 13),
            ),
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)
    sources = result["match_source"].to_list()
    # Neither matches by COSPAR (one designator is shared, the other
    # is exact match but excluded because it's shared too).
    assert sources.count("cospar") == 0
    # Both should match via name_date since names align exactly.
    assert sources.count("name_date") == 2


def test_unique_designator_still_matches_normally_by_cospar() -> None:
    """ADR-014 only routes shared designators around COSPAR.

    A normal, single-occurrence designator without asterisk must
    still go through the COSPAR exact match as before.
    """
    unoosa = _make_unoosa(
        [
            _u_row("2024-001A", name="UNIQUE-SAT"),
            _u_row("2025-313*", name="TriSat-1"),  # shared, will skip
        ]
    )
    celestrak = _make_celestrak(
        [
            _c_row("2024-001A", name_satcat="UNIQUE-SAT"),
            _c_row("2025-313A", name_satcat="OBJECT A"),
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)
    sources = result["match_source"].to_list()
    # The unique designator goes through COSPAR as before.
    assert sources.count("cospar") == 1
    # The asterisk row falls through and ends unmatched.
    assert sources.count("unmatched_unoosa") == 1


def test_row_count_invariant_holds_with_shared_designators() -> None:
    """Every UNOOSA row appears exactly once in the output.

    This is the new invariant per ADR-014, replacing the old
    `result.height == unoosa + celestrak - matched` formula that
    broke for N:1 matches.
    """
    unoosa = _make_unoosa(
        [
            _u_row("2024-001A", name="A"),
            _u_row("2025-313*", name="TriSat-1"),
            _u_row("2025-313*", name="TriSat-2"),
            _u_row("2023-003", name="Tianmu-1 01"),
            _u_row("2023-003", name="Tianmu-1 02"),
        ]
    )
    celestrak = _make_celestrak(
        [
            _c_row("2024-001A", name_satcat="A"),
            _c_row("2025-313A", name_satcat="TriSat-1"),
            _c_row("2025-313B", name_satcat="TriSat-2"),
        ]
    )
    result = match_unoosa_to_celestrak(unoosa, celestrak)
    # 5 UNOOSA rows must all appear in the output exactly once,
    # either matched or unmatched_unoosa.
    matched_rows = result.filter(
        pl.col("match_source").is_in(["cospar", "name_date", "fuzzy"])
    ).height
    unmatched_u = result.filter(pl.col("match_source") == "unmatched_unoosa").height
    assert matched_rows + unmatched_u == 5
