"""Canonical pipeline: orchestrates v0.5.0 Fase 2 end to end.

Single daily entry point that:

    1.  Scrapes UNOOSA and persists the raw snapshot.
    2.  Fetches Celestrak GP and persists it.
    3.  Fetches Celestrak SATCAT and persists it.
    4.  Joins GP + SATCAT into a unified Celestrak DataFrame.
    5.  Matches UNOOSA against the unified Celestrak (hierarchical:
        cospar -> name+date -> fuzzy).
    6.  Builds the canonical DataFrame in the v1 schema shape.
    7.  Validates against ``CanonicalSchema``.
    8.  Persists the canonical snapshot.

Each raw source is persisted **immediately** after a successful
fetch+validate. If a later step fails (Celestrak SATCAT 500, schema
violation in canonical, etc.), the raw snapshots that already
succeeded remain on disk and are usable for debugging or for a
later rebuild. Only the canonical snapshot is conditional on every
step succeeding — we never publish a partial canonical.

Per ADR-011, Celestrak's ``"already_current"`` response is part of
the happy path: when either GP or SATCAT signals no update, the
flow loads the previous local snapshot from disk and continues.
The canonical for today is published with whatever Celestrak data
is freshest available.

The flow is plain Python (no Prefect decorators per ADR-002). It is
called from ``scripts/run_canonical.py`` for both local and CI runs.

References:
    - ADR-002: minimal stack, no orchestrator dependency.
    - ADR-009: canonical schema shape.
    - ADR-010: v0.5.0 scope (no Space-Track yet).
    - ADR-011: Celestrak two-endpoint split, rate stewardship.
    - ADR-013: SATCAT endpoint correction.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from pathlib import Path
from typing import Final, Literal, Protocol

import polars as pl
import structlog

from orbital.ingest.celestrak import (
    GpFetchResult,
    SatcatFetchResult,
    fetch_gp_catalog,
    fetch_satcat_catalog,
)
from orbital.quality.canonical_schemas import validate_canonical
from orbital.quality.celestrak_gp_schemas import validate_celestrak_gp_raw
from orbital.quality.celestrak_satcat_schemas import validate_celestrak_satcat_raw
from orbital.transform.canonical_builder import build_canonical
from orbital.transform.celestrak_join import join_celestrak_sources
from orbital.transform.matching import (
    DEFAULT_FUZZY_THRESHOLD,
    match_unoosa_to_celestrak,
)

__all__ = [
    "CanonicalFlowResult",
    "CelestrakFetchProtocol",
    "UnoosaScrapeProtocol",
    "run_canonical_flow",
]


# --------------------------------------------------------------------------- #
# Constants                                                                    #
# --------------------------------------------------------------------------- #

# Standard hive-partition layout: data/raw/<source>/snapshot_date=YYYY-MM-DD/data.parquet
_PARQUET_FILENAME: Final[str] = "data.parquet"

# Per-source subdirectories under the raw root. Aligns with the
# existing UNOOSA layout from v0.1.1 (data/raw/unoosa/...).
_RAW_UNOOSA_SUBDIR: Final[str] = "unoosa"
_RAW_CELESTRAK_GP_SUBDIR: Final[str] = "celestrak_gp"
_RAW_CELESTRAK_SATCAT_SUBDIR: Final[str] = "celestrak_satcat"
_CANONICAL_SUBDIR: Final[str] = "canonical"

# Mapping from UNOOSA's raw column titles (which preserve the
# registry's official terminology, complete with spaces and title
# case) to the canonical snake_case names the matcher and builder
# expect. The UnoosaIngester from v0.1.1 produces the raw titles;
# this flow renames them at the boundary so the rest of the
# pipeline works with clean identifiers. Raw columns not in this
# map (Remarks, External website, National Designator) are dropped
# because the canonical schema does not consume them.
_UNOOSA_COLUMN_RENAME: Final[dict[str, str]] = {
    "International Designator": "cospar_id",
    "Name of Space Object": "name_unoosa",
    "State of Registry": "state_unoosa",
    "Date of Launch": "launch_date_unoosa",
    "Status": "status",
    "Date of Decay": "date_of_decay",
    "UN Registered": "un_registered",
    "Registration Documents": "registration_documents",
    "Function": "function",
}

_log = structlog.get_logger(__name__)


# --------------------------------------------------------------------------- #
# Protocols                                                                    #
# --------------------------------------------------------------------------- #


class UnoosaScrapeProtocol(Protocol):
    """Callable that returns a validated UNOOSA DataFrame.

    The flow accepts this as a parameter so tests can pass a mock
    that returns synthetic data without hitting the real UNOOSA
    endpoint. In production, ``orbital.ingest.unoosa.scrape_unoosa``
    is the implementation.
    """

    def __call__(self) -> pl.DataFrame: ...


class CelestrakFetchProtocol(Protocol):
    """Callable matching the GP/SATCAT fetch signatures."""

    def __call__(self) -> GpFetchResult | SatcatFetchResult: ...


# --------------------------------------------------------------------------- #
# Result container                                                             #
# --------------------------------------------------------------------------- #


@dataclass(frozen=True)
class CanonicalFlowResult:
    """Outcome of a single ``run_canonical_flow`` invocation.

    Attributes:
        snapshot_date: The date stamped on the canonical and all raw
            snapshots written this run.
        unoosa_rows: Rows fetched from UNOOSA.
        celestrak_gp_status: ``"fresh_snapshot"`` if GP returned
            data, ``"already_current"`` if a stale-but-cached
            snapshot was used.
        celestrak_satcat_status: Idem for SATCAT.
        celestrak_gp_rows: Row count of the GP DataFrame used (fresh
            or cached).
        celestrak_satcat_rows: Row count of the SATCAT DataFrame used.
        joined_rows: Rows after GP+SATCAT join.
        matched_summary: Dict mapping match_source value -> count.
        canonical_rows: Final canonical row count.
        output_paths: Map of ``"unoosa" | "celestrak_gp" |
            "celestrak_satcat" | "canonical"`` to the parquet file
            written.
    """

    snapshot_date: date
    unoosa_rows: int
    celestrak_gp_status: Literal["fresh_snapshot", "already_current"]
    celestrak_satcat_status: Literal["fresh_snapshot", "already_current"]
    celestrak_gp_rows: int
    celestrak_satcat_rows: int
    joined_rows: int
    matched_summary: dict[str, int] = field(default_factory=dict)
    canonical_rows: int = 0
    output_paths: dict[str, Path] = field(default_factory=dict)


# --------------------------------------------------------------------------- #
# Public entry point                                                           #
# --------------------------------------------------------------------------- #


def run_canonical_flow(
    *,
    snapshot_date: date,
    data_root: Path,
    scrape_unoosa: UnoosaScrapeProtocol,
    fetch_gp: CelestrakFetchProtocol = fetch_gp_catalog,
    fetch_satcat: CelestrakFetchProtocol = fetch_satcat_catalog,
    fuzzy_threshold: float = DEFAULT_FUZZY_THRESHOLD,
) -> CanonicalFlowResult:
    """Run the canonical pipeline end to end.

    Args:
        snapshot_date: Date stamped on every snapshot artifact written.
        data_root: Project's data directory (e.g. ``Path("data")``).
            All output parquets land under
            ``{data_root}/raw/...`` and ``{data_root}/canonical/...``.
        scrape_unoosa: UNOOSA scraper. Pass
            ``orbital.ingest.unoosa.scrape_unoosa`` from the caller;
            tests pass a mock.
        fetch_gp: Celestrak GP fetcher. Defaults to
            ``orbital.ingest.celestrak.fetch_gp_catalog``.
        fetch_satcat: Celestrak SATCAT fetcher. Defaults to
            ``orbital.ingest.celestrak.fetch_satcat_catalog``.
        fuzzy_threshold: Fuzzy-match threshold (0.0-1.0) passed to the
            matcher. Default 0.90 per ADR-009.

    Returns:
        ``CanonicalFlowResult`` with row counts, statuses, and
        output paths.

    Raises:
        ValueError: If ``data_root`` does not exist or
            ``snapshot_date`` is not a ``date``.
        Various source-specific errors from the ingesters
        (``CelestrakHTTPError``, schema validation errors, etc.) are
        propagated unchanged.
    """
    _validate_inputs(snapshot_date=snapshot_date, data_root=data_root)

    _log.info("canonical_flow_start", snapshot_date=str(snapshot_date))

    output_paths: dict[str, Path] = {}

    # 1. UNOOSA: scrape + persist eagerly. If GP or SATCAT fail later,
    # this raw snapshot is still on disk and useful for debugging or a
    # later canonical rebuild. The raw snapshot keeps UNOOSA's original
    # column titles; the rename to canonical names happens on a working
    # copy below, so the persisted artifact faithfully reflects the
    # source.
    unoosa_raw = scrape_unoosa()
    assert isinstance(unoosa_raw, pl.DataFrame), (
        f"scrape_unoosa returned {type(unoosa_raw).__name__}, expected DataFrame"
    )
    _log.info("unoosa_scraped", rows=unoosa_raw.height)
    output_paths["unoosa"] = _write_snapshot(
        unoosa_raw,
        data_root / "raw" / _RAW_UNOOSA_SUBDIR,
        snapshot_date=snapshot_date,
    )

    # Rename UNOOSA's raw column titles to the canonical snake_case
    # names the matcher and builder expect. Drops columns the
    # canonical schema does not consume.
    unoosa_df = _normalize_unoosa_columns(unoosa_raw)

    # 2. Celestrak GP: fetch + persist eagerly for the same reason.
    gp_result = fetch_gp()
    assert isinstance(gp_result, GpFetchResult), (
        f"fetch_gp returned {type(gp_result).__name__}, expected GpFetchResult"
    )
    gp_df = _resolve_celestrak_gp(
        gp_result,
        cache_root=data_root / "raw" / _RAW_CELESTRAK_GP_SUBDIR,
    )
    output_paths["celestrak_gp"] = _write_snapshot(
        gp_df,
        data_root / "raw" / _RAW_CELESTRAK_GP_SUBDIR,
        snapshot_date=snapshot_date,
    )

    # 3. Celestrak SATCAT: fetch + persist eagerly.
    satcat_result = fetch_satcat()
    assert isinstance(satcat_result, SatcatFetchResult), (
        f"fetch_satcat returned {type(satcat_result).__name__}, expected SatcatFetchResult"
    )
    satcat_df = _resolve_celestrak_satcat(
        satcat_result,
        cache_root=data_root / "raw" / _RAW_CELESTRAK_SATCAT_SUBDIR,
    )
    output_paths["celestrak_satcat"] = _write_snapshot(
        satcat_df,
        data_root / "raw" / _RAW_CELESTRAK_SATCAT_SUBDIR,
        snapshot_date=snapshot_date,
    )

    # 4. Join GP + SATCAT
    celestrak_df = join_celestrak_sources(gp_df, satcat_df)

    # 5. Match UNOOSA against unified Celestrak
    matched_df = match_unoosa_to_celestrak(
        unoosa_df, celestrak_df, fuzzy_threshold=fuzzy_threshold
    )

    matched_summary: dict[str, int] = _summarize_match_sources(matched_df)

    # 6. Build canonical
    canonical_df = build_canonical(matched_df, snapshot_date=snapshot_date)
    canonical_df = validate_canonical(canonical_df)

    # 7. Persist canonical. Done last because it depends on every
    # raw source being valid; if any earlier step failed, this code
    # was never reached and the canonical for today does not exist
    # — which is correct: we never publish a partial canonical.
    output_paths["canonical"] = _write_snapshot(
        canonical_df,
        data_root / _CANONICAL_SUBDIR,
        snapshot_date=snapshot_date,
    )

    result = CanonicalFlowResult(
        snapshot_date=snapshot_date,
        unoosa_rows=unoosa_df.height,
        celestrak_gp_status=gp_result.status,
        celestrak_satcat_status=satcat_result.status,
        celestrak_gp_rows=gp_df.height,
        celestrak_satcat_rows=satcat_df.height,
        joined_rows=celestrak_df.height,
        matched_summary=matched_summary,
        canonical_rows=canonical_df.height,
        output_paths=output_paths,
    )

    _log.info(
        "canonical_flow_complete",
        snapshot_date=str(snapshot_date),
        canonical_rows=canonical_df.height,
        match_summary=matched_summary,
        output_paths={k: str(v) for k, v in output_paths.items()},
    )
    return result


# --------------------------------------------------------------------------- #
# Celestrak resolution: fresh or cached fallback                               #
# --------------------------------------------------------------------------- #


def _resolve_celestrak_gp(
    result: GpFetchResult,
    *,
    cache_root: Path,
) -> pl.DataFrame:
    """Return a GP DataFrame: fresh from response or last cached snapshot."""
    if result.status == "fresh_snapshot":
        assert result.dataframe is not None, "fresh_snapshot must have dataframe"
        return result.dataframe
    cached = _load_latest_snapshot(cache_root)
    if cached is None:
        raise RuntimeError(
            f"Celestrak GP returned 'already_current' but no cached snapshot "
            f"exists at {cache_root}. First run must reach a fresh response."
        )
    _log.info(
        "celestrak_gp_cache_used",
        celestrak_message=result.celestrak_message,
        cached_rows=cached.height,
    )
    return validate_celestrak_gp_raw(cached)


def _resolve_celestrak_satcat(
    result: SatcatFetchResult,
    *,
    cache_root: Path,
) -> pl.DataFrame:
    """Return a SATCAT DataFrame: fresh from response or last cached snapshot."""
    if result.status == "fresh_snapshot":
        assert result.dataframe is not None, "fresh_snapshot must have dataframe"
        return result.dataframe
    cached = _load_latest_snapshot(cache_root)
    if cached is None:
        raise RuntimeError(
            f"Celestrak SATCAT returned 'already_current' but no cached snapshot "
            f"exists at {cache_root}. First run must reach a fresh response."
        )
    _log.info(
        "celestrak_satcat_cache_used",
        celestrak_message=result.celestrak_message,
        cached_rows=cached.height,
    )
    return validate_celestrak_satcat_raw(cached)


def _load_latest_snapshot(cache_root: Path) -> pl.DataFrame | None:
    """Find and load the most recent snapshot under a hive-partitioned root.

    Returns ``None`` if no snapshot exists yet (first run on a fresh
    repo). Otherwise returns the DataFrame from the
    lexicographically-last ``snapshot_date=YYYY-MM-DD`` directory,
    which is also the most recent because of the date format.

    The returned DataFrame inherits whatever dtypes were stored in
    the parquet file; the caller is expected to revalidate before
    using it.
    """
    if not cache_root.exists():
        return None
    snapshot_dirs = sorted(
        d
        for d in cache_root.iterdir()
        if d.is_dir() and d.name.startswith("snapshot_date=")
    )
    if not snapshot_dirs:
        return None
    latest = snapshot_dirs[-1]
    parquet_path = latest / _PARQUET_FILENAME
    if not parquet_path.exists():
        return None
    return pl.read_parquet(parquet_path)


# --------------------------------------------------------------------------- #
# Persistence                                                                  #
# --------------------------------------------------------------------------- #


def _write_snapshot(
    df: pl.DataFrame,
    root: Path,
    *,
    snapshot_date: date,
) -> Path:
    """Write ``df`` to ``{root}/snapshot_date=YYYY-MM-DD/data.parquet``."""
    assert isinstance(df, pl.DataFrame), (
        f"df must be pl.DataFrame, got {type(df).__name__}"
    )
    snapshot_dir = root / f"snapshot_date={snapshot_date.isoformat()}"
    snapshot_dir.mkdir(parents=True, exist_ok=True)
    output_path = snapshot_dir / _PARQUET_FILENAME
    df.write_parquet(output_path, compression="zstd", compression_level=3)
    assert output_path.exists(), f"write succeeded but file not found: {output_path}"
    return output_path


# --------------------------------------------------------------------------- #
# Internal helpers                                                             #
# --------------------------------------------------------------------------- #


def _normalize_unoosa_columns(unoosa_raw: pl.DataFrame) -> pl.DataFrame:
    """Rename UNOOSA's raw column titles to canonical snake_case names.

    The ``UnoosaIngester`` from v0.1.1 produces a DataFrame whose
    columns are the registry's official titles ("International
    Designator", "Name of Space Object", etc.). The matcher and the
    canonical builder expect snake_case names. This function bridges
    the two: it renames the nine columns the canonical pipeline
    consumes and drops the rest (Remarks, External website, National
    Designator), which the canonical schema does not include.

    Args:
        unoosa_raw: DataFrame straight from the UNOOSA scraper.

    Returns:
        DataFrame with exactly the nine canonical UNOOSA columns,
        renamed.

    Raises:
        ValueError: If any expected raw column is missing — that
            would mean the UNOOSA scraper's output schema changed
            and the canonical pipeline needs updating.
    """
    assert isinstance(unoosa_raw, pl.DataFrame), (
        f"unoosa_raw must be pl.DataFrame, got {type(unoosa_raw).__name__}"
    )
    missing = set(_UNOOSA_COLUMN_RENAME) - set(unoosa_raw.columns)
    if missing:
        raise ValueError(
            f"UNOOSA scraper output is missing expected columns: {sorted(missing)}. "
            "The scraper's schema may have changed; the canonical pipeline's "
            "_UNOOSA_COLUMN_RENAME map needs updating."
        )
    renamed = unoosa_raw.rename(_UNOOSA_COLUMN_RENAME)
    return renamed.select(list(_UNOOSA_COLUMN_RENAME.values()))


def _summarize_match_sources(matched_df: pl.DataFrame) -> dict[str, int]:
    """Count rows per ``match_source`` value for the result summary."""
    if matched_df.height == 0:
        return {}
    counts = matched_df["match_source"].value_counts(sort=True)
    return {row[0]: row[1] for row in counts.iter_rows()}


def _validate_inputs(*, snapshot_date: date, data_root: Path) -> None:
    """Pre-flight validation per Power of 10 rule 7."""
    if not isinstance(snapshot_date, date):
        raise TypeError(
            f"snapshot_date must be a datetime.date, got {type(snapshot_date).__name__}"
        )
    assert isinstance(data_root, Path), (
        f"data_root must be a Path, got {type(data_root).__name__}"
    )
    if not data_root.exists():
        raise ValueError(f"data_root does not exist: {data_root}")
    if not data_root.is_dir():
        raise ValueError(f"data_root is not a directory: {data_root}")
