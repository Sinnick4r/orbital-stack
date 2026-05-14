"""One-off: re-run the canonical flow using the cached UNOOSA snapshot.

When testing the flow end-to-end iteratively, re-scraping UNOOSA
every time costs ~20 minutes. If the most recent UNOOSA snapshot
on disk is still acceptable for our purposes (date is fresh enough,
schema matches), we can reuse it and only re-fetch the Celestrak
sources. This script does exactly that.

Usage:

    uv run python scripts/run_canonical_with_cached_unoosa.py

This script is intentionally separate from ``run_canonical.py`` so
the production entry point stays clean and unambiguous about doing
the full scrape. This one is for development iteration only.
"""

from __future__ import annotations

import sys
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import logging  # noqa: E402
from datetime import UTC, datetime  # noqa: E402

import polars as pl  # noqa: E402
import structlog  # noqa: E402
from pipelines.flows.canonical_flow import run_canonical_flow  # noqa: E402

from orbital.utils.paths import PROJECT_ROOT  # noqa: E402


def _configure_logging() -> None:
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )


def _find_latest_unoosa_snapshot(data_root: Path) -> Path:
    """Return the path to the most recent UNOOSA snapshot on disk."""
    unoosa_root = data_root / "raw" / "unoosa"
    if not unoosa_root.exists():
        raise FileNotFoundError(
            f"No UNOOSA snapshot directory at {unoosa_root}. "
            "Run scripts/run_canonical.py at least once first."
        )
    snapshot_dirs = sorted(
        d
        for d in unoosa_root.iterdir()
        if d.is_dir() and d.name.startswith("snapshot_date=")
    )
    if not snapshot_dirs:
        raise FileNotFoundError(
            f"No UNOOSA snapshots under {unoosa_root}. "
            "Run scripts/run_canonical.py at least once first."
        )
    latest_parquet = snapshot_dirs[-1] / "data.parquet"
    if not latest_parquet.exists():
        raise FileNotFoundError(
            f"Snapshot directory exists but data.parquet missing: {latest_parquet}"
        )
    return latest_parquet


def main() -> int:
    _configure_logging()
    log = structlog.get_logger(__name__)

    data_root = PROJECT_ROOT / "data"
    if not data_root.exists():
        print(f"ERROR: data root not found at {data_root}", file=sys.stderr)
        return 1

    cached_path = _find_latest_unoosa_snapshot(data_root)
    cached_df = pl.read_parquet(cached_path)
    log.info(
        "using_cached_unoosa",
        path=str(cached_path),
        rows=cached_df.height,
    )

    def _scrape_from_cache() -> pl.DataFrame:
        """Return the pre-loaded cached UNOOSA DataFrame."""
        return cached_df

    try:
        result = run_canonical_flow(
            snapshot_date=datetime.now(tz=UTC).date(),
            data_root=data_root,
            scrape_unoosa=_scrape_from_cache,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: canonical flow failed: {exc!r}", file=sys.stderr)
        return 1

    print("", file=sys.stderr)
    print("=" * 70, file=sys.stderr)
    print(
        f"Canonical flow complete for snapshot_date={result.snapshot_date}",
        file=sys.stderr,
    )
    print(f"(Used cached UNOOSA from {cached_path})", file=sys.stderr)
    print("=" * 70, file=sys.stderr)
    print(f"  UNOOSA rows (cached):      {result.unoosa_rows:>8,}", file=sys.stderr)
    print(
        f"  Celestrak GP rows:         {result.celestrak_gp_rows:>8,}  "
        f"(status: {result.celestrak_gp_status})",
        file=sys.stderr,
    )
    print(
        f"  Celestrak SATCAT rows:     {result.celestrak_satcat_rows:>8,}  "
        f"(status: {result.celestrak_satcat_status})",
        file=sys.stderr,
    )
    print(f"  Joined Celestrak rows:     {result.joined_rows:>8,}", file=sys.stderr)
    print(f"  Canonical rows:            {result.canonical_rows:>8,}", file=sys.stderr)
    print("", file=sys.stderr)
    print("  Match distribution:", file=sys.stderr)
    for source, count in sorted(result.matched_summary.items()):
        print(f"    {source:<25} {count:>8,}", file=sys.stderr)
    print("", file=sys.stderr)
    print("  Output paths:", file=sys.stderr)
    for name, path in result.output_paths.items():
        print(f"    {name:<20} {path}", file=sys.stderr)
    print("=" * 70, file=sys.stderr)
    return 0


if __name__ == "__main__":
    sys.exit(main())
