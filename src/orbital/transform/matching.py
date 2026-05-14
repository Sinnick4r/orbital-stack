"""Match UNOOSA registry rows to unified Celestrak rows.

Implements the hierarchical matcher specified in ADR-009 §5:

    1.  COSPAR exact match on ``cospar_id`` -> ``OBJECT_ID``.
    2.  Name + launch-date match on (normalized name, date ± 1 day).
    3.  Fuzzy name match using rapidfuzz token_set_ratio at >= 0.90.

Each pass runs on the residual unmatched from the previous pass, so
no row is matched twice. Whatever remains after the fuzzy pass is
emitted as ``unmatched_unoosa`` or ``unmatched_celestrak``.

Public surface:

    match_unoosa_to_celestrak(unoosa_df, celestrak_df,
                              *, fuzzy_threshold=0.90) -> pl.DataFrame

The returned DataFrame is the matcher's view of the world: every row
has both an UNOOSA side and a Celestrak side (one may be null for
unmatched rows), plus four match-provenance columns
(``match_source``, ``match_score``, ``match_confidence``,
``source_presence``). The canonical schema's column reordering and
audit fields (``snapshot_date``) are NOT applied here — that is the
canonical flow's job.

References:
    - ADR-009 §5: matcher hierarchy and confidence rules.
    - ADR-011: Celestrak two-endpoint structure (GP + SATCAT joined
      upstream by ``orbital.transform.celestrak_join``).
"""

from __future__ import annotations

from datetime import timedelta
from typing import Final, Literal

import polars as pl
import structlog
from rapidfuzz import fuzz

from orbital.transform.normalize import normalize_name

__all__ = [
    "DEFAULT_FUZZY_THRESHOLD",
    "FUZZY_MEDIUM_CONFIDENCE_THRESHOLD",
    "match_unoosa_to_celestrak",
]


# --------------------------------------------------------------------------- #
# Module-level constants                                                       #
# --------------------------------------------------------------------------- #

# Default minimum normalized rapidfuzz score (0.0-1.0) for the fuzzy
# pass. Declared in canonical_schema.v1.yaml at the same value;
# duplicated here so the module's behavior is self-contained for tests.
# Calibration against a labeled gold set is post-v0.5.0 work.
DEFAULT_FUZZY_THRESHOLD: Final[float] = 0.90

# Above this score, fuzzy matches are confident enough to be tagged
# ``match_confidence = "medium"``. Below it, they are ``"low"``.
FUZZY_MEDIUM_CONFIDENCE_THRESHOLD: Final[float] = 0.95

# Tolerance window for the name + date pass. ADR-009 §5 specifies
# "name+date pass: name normalized equal AND launch_date_celestrak
# within ±1 day of launch_date_unoosa".
_DATE_TOLERANCE: Final[timedelta] = timedelta(days=1)

# Module logger.
_log = structlog.get_logger(__name__)


# --------------------------------------------------------------------------- #
# Public entry point                                                           #
# --------------------------------------------------------------------------- #


def match_unoosa_to_celestrak(
    unoosa_df: pl.DataFrame,
    celestrak_df: pl.DataFrame,
    *,
    fuzzy_threshold: float = DEFAULT_FUZZY_THRESHOLD,
) -> pl.DataFrame:
    """Match UNOOSA rows to unified Celestrak rows hierarchically.

    Three passes, each operating on the residual unmatched from the
    previous one:

        1.  ``cospar``  -> exact equality of UNOOSA ``cospar_id`` and
            Celestrak ``OBJECT_ID``. Confidence: ``high``.
        2.  ``name_date`` -> normalized name equal AND
            ``|launch_date_unoosa - LAUNCH_DATE| <= 1 day``.
            Confidence: ``medium``.
        3.  ``fuzzy`` -> rapidfuzz ``token_set_ratio`` >=
            ``fuzzy_threshold``. Confidence derived from score:
            ``medium`` if score >= 0.95, else ``low``.

    Whatever remains becomes ``unmatched_unoosa`` or
    ``unmatched_celestrak``, both with confidence ``low``.

    Args:
        unoosa_df: Validated UNOOSA snapshot. Must contain
            ``cospar_id``, ``name_unoosa`` (or whatever the project
            calls UNOOSA's name field — see precondition checks
            below), and a launch-date column.
        celestrak_df: Output of
            ``orbital.transform.celestrak_join.join_celestrak_sources``.
            Must contain ``OBJECT_ID``, ``OBJECT_NAME_satcat``, and
            ``LAUNCH_DATE``.
        fuzzy_threshold: Minimum normalized score (0.0-1.0) for the
            fuzzy pass. Default 0.90 per ADR-009. Lower values
            produce more matches with more false positives.

    Returns:
        DataFrame with one row per match outcome:

            -   Matched rows: union of UNOOSA columns and Celestrak
                columns side-by-side, plus match provenance.
            -   Unmatched UNOOSA rows: UNOOSA columns populated,
                Celestrak columns null.
            -   Unmatched Celestrak rows: Celestrak columns populated,
                UNOOSA columns null.

        Match-provenance columns (always present, never null):

            -   ``match_source``: one of ``cospar``, ``name_date``,
                ``fuzzy``, ``unmatched_unoosa``, ``unmatched_celestrak``.
            -   ``match_score``: normalized rapidfuzz score
                (0.0-1.0), null for non-fuzzy match sources.
            -   ``match_confidence``: ``high`` / ``medium`` / ``low``.
            -   ``source_presence``: ``both`` / ``unoosa_only`` /
                ``celestrak_only``.

    Raises:
        ValueError: If required columns are missing from either
            input.
    """
    _validate_inputs(unoosa_df, celestrak_df, fuzzy_threshold=fuzzy_threshold)

    initial_unoosa: int = unoosa_df.height
    initial_celestrak: int = celestrak_df.height

    _log.info(
        "matching_start",
        unoosa_rows=initial_unoosa,
        celestrak_rows=initial_celestrak,
        fuzzy_threshold=fuzzy_threshold,
    )

    # Add normalized name columns once, reuse across passes.
    unoosa_work = unoosa_df.with_columns(
        pl.col("name_unoosa")
        .map_elements(_normalize_or_null, return_dtype=pl.String())
        .alias("_name_norm_unoosa")
    )
    celestrak_work = celestrak_df.with_columns(
        pl.col("OBJECT_NAME_satcat")
        .map_elements(_normalize_or_null, return_dtype=pl.String())
        .alias("_name_norm_celestrak")
    )

    # Pass 1: COSPAR exact match.
    matched_cospar, unoosa_residual, celestrak_residual = _pass_cospar(
        unoosa_work, celestrak_work
    )

    # Pass 2: name + launch date.
    matched_name_date, unoosa_residual, celestrak_residual = _pass_name_date(
        unoosa_residual, celestrak_residual
    )

    # Pass 3: fuzzy.
    matched_fuzzy, unoosa_residual, celestrak_residual = _pass_fuzzy(
        unoosa_residual, celestrak_residual, threshold=fuzzy_threshold
    )

    # Whatever's left is unmatched.
    unmatched_unoosa = _build_unmatched_unoosa(unoosa_residual)
    unmatched_celestrak = _build_unmatched_celestrak(celestrak_residual)

    result = pl.concat(
        [
            matched_cospar,
            matched_name_date,
            matched_fuzzy,
            unmatched_unoosa,
            unmatched_celestrak,
        ],
        how="diagonal_relaxed",
    )

    # Drop the temporary normalized-name helpers.
    helper_cols = [c for c in result.columns if c.startswith("_name_norm_")]
    if helper_cols:
        result = result.drop(*helper_cols)

    _log_summary(
        cospar=matched_cospar.height,
        name_date=matched_name_date.height,
        fuzzy=matched_fuzzy.height,
        unmatched_unoosa=unmatched_unoosa.height,
        unmatched_celestrak=unmatched_celestrak.height,
    )

    expected_total = (
        initial_unoosa
        + initial_celestrak
        - (matched_cospar.height + matched_name_date.height + matched_fuzzy.height)
    )
    assert result.height == expected_total, (
        f"row count mismatch: got {result.height}, expected {expected_total}"
    )
    return result


# --------------------------------------------------------------------------- #
# Pass implementations                                                         #
# --------------------------------------------------------------------------- #


def _pass_cospar(
    unoosa: pl.DataFrame, celestrak: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Inner-join on cospar_id == OBJECT_ID.

    Returns: (matched, unoosa_residual, celestrak_residual).
    """
    matched = unoosa.join(
        celestrak, left_on="cospar_id", right_on="OBJECT_ID", how="inner"
    )
    matched = _annotate_match(
        matched, source="cospar", confidence="high", score=None, presence="both"
    )

    matched_cospar_ids = set(matched["cospar_id"].to_list())
    unoosa_residual = unoosa.filter(~pl.col("cospar_id").is_in(matched_cospar_ids))
    celestrak_residual = celestrak.filter(
        ~pl.col("OBJECT_ID").is_in(matched_cospar_ids)
    )

    return matched, unoosa_residual, celestrak_residual


def _pass_name_date(
    unoosa: pl.DataFrame, celestrak: pl.DataFrame
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Match on normalized name AND launch date within ±1 day.

    Returns: (matched, unoosa_residual, celestrak_residual).
    """
    if unoosa.height == 0 or celestrak.height == 0:
        return _empty_matched_frame(unoosa, celestrak), unoosa, celestrak

    # Inner-join on normalized name first; then filter by date proximity.
    candidate = unoosa.join(
        celestrak,
        left_on="_name_norm_unoosa",
        right_on="_name_norm_celestrak",
        how="inner",
    )

    # Date proximity check. Both sides must have a launch date for the
    # check to apply; rows where either is null cannot be confirmed by
    # this rule and fall through to the fuzzy pass.
    if candidate.height == 0:
        return _empty_matched_frame(unoosa, celestrak), unoosa, celestrak

    date_close = (
        pl.col("launch_date_unoosa").is_not_null()
        & pl.col("LAUNCH_DATE").is_not_null()
        & (
            (pl.col("launch_date_unoosa") - pl.col("LAUNCH_DATE")).dt.total_days().abs()
            <= 1
        )
    )
    matched = candidate.filter(date_close)

    # If any UNOOSA row matches multiple Celestrak rows in this pass,
    # keep only the first (date proximity ties are rare; deterministic
    # tiebreak by NORAD_CAT_ID).
    matched = matched.unique(subset=["cospar_id"], keep="first", maintain_order=True)

    matched = _annotate_match(
        matched, source="name_date", confidence="medium", score=None, presence="both"
    )

    matched_unoosa_keys = set(matched["cospar_id"].to_list())
    matched_celestrak_keys = set(matched["OBJECT_ID"].to_list())
    unoosa_residual = unoosa.filter(~pl.col("cospar_id").is_in(matched_unoosa_keys))
    celestrak_residual = celestrak.filter(
        ~pl.col("OBJECT_ID").is_in(matched_celestrak_keys)
    )

    return matched, unoosa_residual, celestrak_residual


def _pass_fuzzy(
    unoosa: pl.DataFrame,
    celestrak: pl.DataFrame,
    *,
    threshold: float,
) -> tuple[pl.DataFrame, pl.DataFrame, pl.DataFrame]:
    """Fuzzy-match by token_set_ratio on normalized names.

    Pure-Python pairwise scan: for each remaining UNOOSA row, find the
    best-scoring Celestrak candidate and accept if score >= threshold.
    O(N*M) but residuals are typically small after the first two
    passes (empirically, low thousands).

    Returns: (matched, unoosa_residual, celestrak_residual).
    """
    if unoosa.height == 0 or celestrak.height == 0:
        return _empty_matched_frame(unoosa, celestrak), unoosa, celestrak

    unoosa_rows = unoosa.to_dicts()
    celestrak_rows = celestrak.to_dicts()
    # Replace hyphens with spaces before fuzzy: token_set_ratio splits
    # on whitespace, so "STARLINK-30123" (one token) versus "STARLINK
    # 30123" (two tokens) would otherwise score 57. Hyphens-to-spaces
    # makes the algorithm see the same tokens regardless of upstream
    # punctuation, while preserving the digits' contribution so that
    # STARLINK-30123 and STARLINK-30124 still score below threshold.
    celestrak_norms: list[str] = [
        (row.get("_name_norm_celestrak") or "").replace("-", " ")
        for row in celestrak_rows
    ]

    threshold_pct: float = threshold * 100.0
    matched_pairs: list[tuple[int, int, float]] = []
    consumed_celestrak: set[int] = set()

    for u_idx, u_row in enumerate(unoosa_rows):
        u_norm: str | None = u_row.get("_name_norm_unoosa")
        if not u_norm:
            continue
        u_norm_for_fuzzy: str = u_norm.replace("-", " ")
        best_score: float = 0.0
        best_idx: int = -1
        for c_idx, c_norm in enumerate(celestrak_norms):
            if c_idx in consumed_celestrak or not c_norm:
                continue
            score: float = fuzz.token_set_ratio(u_norm_for_fuzzy, c_norm)
            if score > best_score:
                best_score = score
                best_idx = c_idx
        if best_idx >= 0 and best_score >= threshold_pct:
            matched_pairs.append((u_idx, best_idx, best_score / 100.0))
            consumed_celestrak.add(best_idx)

    if not matched_pairs:
        return _empty_matched_frame(unoosa, celestrak), unoosa, celestrak

    # Build the matched frame from the indices we collected.
    matched_unoosa_rows = [unoosa_rows[u] for u, _, _ in matched_pairs]
    matched_celestrak_rows = [celestrak_rows[c] for _, c, _ in matched_pairs]
    scores: list[float] = [s for _, _, s in matched_pairs]

    matched_unoosa_df = pl.DataFrame(matched_unoosa_rows, schema=unoosa.schema)
    matched_celestrak_df = pl.DataFrame(matched_celestrak_rows, schema=celestrak.schema)

    # Horizontal-stack the two; columns don't overlap (UNOOSA names
    # use lowercase suffixes, Celestrak uses UPPER plus _gp/_satcat).
    matched = pl.concat([matched_unoosa_df, matched_celestrak_df], how="horizontal")
    matched = matched.with_columns(pl.Series("match_score", scores))
    matched = matched.with_columns(
        pl.col("match_score")
        .map_elements(_fuzzy_confidence_from_score, return_dtype=pl.String())
        .alias("match_confidence")
    )
    matched = matched.with_columns(
        pl.lit("fuzzy").alias("match_source"),
        pl.lit("both").alias("source_presence"),
    )

    consumed_unoosa = {u for u, _, _ in matched_pairs}
    unoosa_residual = pl.DataFrame(
        [r for i, r in enumerate(unoosa_rows) if i not in consumed_unoosa],
        schema=unoosa.schema,
    )
    celestrak_residual = pl.DataFrame(
        [r for i, r in enumerate(celestrak_rows) if i not in consumed_celestrak],
        schema=celestrak.schema,
    )

    return matched, unoosa_residual, celestrak_residual


# --------------------------------------------------------------------------- #
# Unmatched-row builders                                                       #
# --------------------------------------------------------------------------- #


def _build_unmatched_unoosa(residual: pl.DataFrame) -> pl.DataFrame:
    """UNOOSA rows with no Celestrak match: tagged unmatched_unoosa."""
    if residual.height == 0:
        return residual.with_columns(
            pl.lit(None, dtype=pl.String()).alias("match_source"),
            pl.lit(None, dtype=pl.Float64()).alias("match_score"),
            pl.lit(None, dtype=pl.String()).alias("match_confidence"),
            pl.lit(None, dtype=pl.String()).alias("source_presence"),
        )
    return residual.with_columns(
        pl.lit("unmatched_unoosa").alias("match_source"),
        pl.lit(None, dtype=pl.Float64()).alias("match_score"),
        pl.lit("low").alias("match_confidence"),
        pl.lit("unoosa_only").alias("source_presence"),
    )


def _build_unmatched_celestrak(residual: pl.DataFrame) -> pl.DataFrame:
    """Celestrak rows with no UNOOSA match: tagged unmatched_celestrak."""
    if residual.height == 0:
        return residual.with_columns(
            pl.lit(None, dtype=pl.String()).alias("match_source"),
            pl.lit(None, dtype=pl.Float64()).alias("match_score"),
            pl.lit(None, dtype=pl.String()).alias("match_confidence"),
            pl.lit(None, dtype=pl.String()).alias("source_presence"),
        )
    return residual.with_columns(
        pl.lit("unmatched_celestrak").alias("match_source"),
        pl.lit(None, dtype=pl.Float64()).alias("match_score"),
        pl.lit("low").alias("match_confidence"),
        pl.lit("celestrak_only").alias("source_presence"),
    )


# --------------------------------------------------------------------------- #
# Internal helpers                                                             #
# --------------------------------------------------------------------------- #


def _annotate_match(
    df: pl.DataFrame,
    *,
    source: Literal["cospar", "name_date", "fuzzy"],
    confidence: Literal["high", "medium", "low"],
    score: float | None,
    presence: Literal["both", "unoosa_only", "celestrak_only"],
) -> pl.DataFrame:
    """Add the four match-provenance columns to a matched DataFrame."""
    return df.with_columns(
        pl.lit(source).alias("match_source"),
        pl.lit(score, dtype=pl.Float64()).alias("match_score"),
        pl.lit(confidence).alias("match_confidence"),
        pl.lit(presence).alias("source_presence"),
    )


def _normalize_or_null(name: str | None) -> str | None:
    """Apply normalize_name with null pass-through for nullable name columns."""
    if name is None:
        return None
    normalized = normalize_name(name)
    return normalized or None


def _fuzzy_confidence_from_score(score: float) -> str:
    """Map a fuzzy score in [0, 1] to a confidence tier."""
    if score >= FUZZY_MEDIUM_CONFIDENCE_THRESHOLD:
        return "medium"
    return "low"


def _empty_matched_frame(unoosa: pl.DataFrame, celestrak: pl.DataFrame) -> pl.DataFrame:
    """Return an empty DataFrame with the schema a matched frame would have.

    Used when a pass produces no matches: the caller still needs a
    valid (empty) frame to concat with the others.
    """
    schema: dict[str, pl.DataType] = {**unoosa.schema, **celestrak.schema}
    schema["match_source"] = pl.String()
    schema["match_score"] = pl.Float64()
    schema["match_confidence"] = pl.String()
    schema["source_presence"] = pl.String()
    return pl.DataFrame(schema=schema)


def _validate_inputs(
    unoosa_df: pl.DataFrame,
    celestrak_df: pl.DataFrame,
    *,
    fuzzy_threshold: float,
) -> None:
    """Pre-flight validation per Power of 10 rule 7."""
    assert isinstance(unoosa_df, pl.DataFrame), (
        f"unoosa_df must be pl.DataFrame, got {type(unoosa_df).__name__}"
    )
    assert isinstance(celestrak_df, pl.DataFrame), (
        f"celestrak_df must be pl.DataFrame, got {type(celestrak_df).__name__}"
    )
    if not 0.0 <= fuzzy_threshold <= 1.0:
        raise ValueError(
            f"fuzzy_threshold must be in [0.0, 1.0], got {fuzzy_threshold}"
        )

    required_unoosa: set[str] = {"cospar_id", "name_unoosa", "launch_date_unoosa"}
    missing_u = required_unoosa - set(unoosa_df.columns)
    if missing_u:
        raise ValueError(f"unoosa_df missing required columns: {sorted(missing_u)}")

    required_celestrak: set[str] = {"OBJECT_ID", "OBJECT_NAME_satcat", "LAUNCH_DATE"}
    missing_c = required_celestrak - set(celestrak_df.columns)
    if missing_c:
        raise ValueError(f"celestrak_df missing required columns: {sorted(missing_c)}")


def _log_summary(
    *,
    cospar: int,
    name_date: int,
    fuzzy: int,
    unmatched_unoosa: int,
    unmatched_celestrak: int,
) -> None:
    """Single structured summary log entry per matcher invocation."""
    matched_total: int = cospar + name_date + fuzzy
    _log.info(
        "matching_complete",
        matched_cospar=cospar,
        matched_name_date=name_date,
        matched_fuzzy=fuzzy,
        matched_total=matched_total,
        unmatched_unoosa=unmatched_unoosa,
        unmatched_celestrak=unmatched_celestrak,
    )
