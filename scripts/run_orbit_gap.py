"""Compute the orbit_gap metric from a canonical snapshot and persist it.

Reads a canonical snapshot from disk, computes the registration-gap
metrics, validates the output against ``OrbitGapSchema``, and writes it
to ``data/enriched/orbit_gap/snapshot_date=YYYY-MM-DD/data.parquet``.

This step is intentionally decoupled from ``canonical_flow``: the flow
builds and persists the canonical, and this script consumes that
persisted artifact independently. That keeps the gap computation
re-runnable against any stored snapshot without re-running ingestion.

Usage:

    # Use the most recent canonical snapshot on disk:
    uv run python scripts/run_orbit_gap.py

    # Or target a specific snapshot date:
    uv run python scripts/run_orbit_gap.py --snapshot-date 2026-06-19
"""

from __future__ import annotations

import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import argparse  # noqa: E402
import logging  # noqa: E402
from datetime import date  # noqa: E402

import polars as pl  # noqa: E402
import structlog  # noqa: E402

from orbital.analysis.orbit_gap import compute_orbit_gap  # noqa: E402
from orbital.quality.orbit_gap_schemas import validate_orbit_gap  # noqa: E402
from orbital.utils.paths import PROJECT_ROOT  # noqa: E402

_PARQUET_FILENAME = "data.parquet"
_log = structlog.get_logger()


def _configure_logging() -> None:
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )


def _resolve_canonical_path(data_root: Path, snapshot_date: date | None) -> Path:
    """Find the canonical parquet to read.

    If ``snapshot_date`` is given, target that partition directly.
    Otherwise pick the lexicographically-last (most recent) snapshot.
    """
    canonical_root = data_root / "canonical"
    if not canonical_root.exists():
        raise FileNotFoundError(
            f"No canonical directory at {canonical_root}. Run scripts/run_canonical.py first."
        )

    if snapshot_date is not None:
        path = canonical_root / f"snapshot_date={snapshot_date.isoformat()}" / _PARQUET_FILENAME
        if not path.exists():
            raise FileNotFoundError(f"No canonical snapshot at {path}")
        return path

    snapshot_dirs = sorted(
        d for d in canonical_root.iterdir() if d.is_dir() and d.name.startswith("snapshot_date=")
    )
    if not snapshot_dirs:
        raise FileNotFoundError(f"No canonical snapshots under {canonical_root}")
    latest = snapshot_dirs[-1] / _PARQUET_FILENAME
    if not latest.exists():
        raise FileNotFoundError(f"Latest canonical dir has no parquet: {latest}")
    return latest


def _snapshot_date_from_path(canonical_path: Path) -> date:
    """Extract the snapshot date from a hive-partitioned canonical path.

    The gap output reuses the same snapshot_date as its source canonical,
    so the two artifacts line up partition-for-partition.
    """
    partition = canonical_path.parent.name  # snapshot_date=YYYY-MM-DD
    iso = partition.removeprefix("snapshot_date=")
    return date.fromisoformat(iso)


def _write_gap(df: pl.DataFrame, data_root: Path, *, snapshot_date: date) -> Path:
    """Write the validated gap table to its hive partition."""
    assert df.height > 0, "refusing to write an empty orbit_gap table"
    gap_dir = data_root / "enriched" / "orbit_gap" / f"snapshot_date={snapshot_date.isoformat()}"
    gap_dir.mkdir(parents=True, exist_ok=True)
    output_path = gap_dir / _PARQUET_FILENAME
    df.write_parquet(output_path, compression="zstd", compression_level=3)
    assert output_path.exists(), f"write succeeded but file not found: {output_path}"
    return output_path


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Compute and persist orbit_gap.")
    parser.add_argument(
        "--snapshot-date",
        type=date.fromisoformat,
        default=None,
        help="Canonical snapshot date (YYYY-MM-DD). Defaults to the most recent.",
    )
    return parser.parse_args()


def main() -> None:
    _configure_logging()
    args = _parse_args()
    data_root = PROJECT_ROOT / "data"

    canonical_path = _resolve_canonical_path(data_root, args.snapshot_date)
    snapshot_date = _snapshot_date_from_path(canonical_path)
    _log.info(
        "orbit_gap_script_start",
        canonical=str(canonical_path),
        snapshot_date=str(snapshot_date),
    )

    canonical = pl.read_parquet(canonical_path)
    gap = compute_orbit_gap(canonical)
    validated = validate_orbit_gap(gap)
    output_path = _write_gap(validated, data_root, snapshot_date=snapshot_date)

    # Brief human-readable summary.
    totals = validated.group_by("metric").agg(pl.col("value").sum().alias("total")).sort("metric")
    print()
    print("=" * 70)
    print(f"orbit_gap computed for snapshot_date={snapshot_date}")
    print("=" * 70)
    print(f"  Source canonical: {canonical_path}")
    print(f"  Output rows:      {validated.height:,}")
    print(f"  Output path:      {output_path}")
    print()
    print("  Metric totals:")
    for row in totals.iter_rows(named=True):
        print(f"    {row['metric']:<24} {row['total']:>8,}")
    print("=" * 70)

    _log.info(
        "orbit_gap_script_complete",
        snapshot_date=str(snapshot_date),
        output_rows=validated.height,
        output_path=str(output_path),
    )


if __name__ == "__main__":
    main()
