"""Entry point: run the canonical flow against real upstream data.

Usage:

    uv run python scripts/run_canonical.py
    uv run python scripts/run_canonical.py --snapshot-date 2026-04-26

Writes four parquet snapshots under ``data/``:

    data/raw/unoosa/snapshot_date=YYYY-MM-DD/data.parquet
    data/raw/celestrak_gp/snapshot_date=YYYY-MM-DD/data.parquet
    data/raw/celestrak_satcat/snapshot_date=YYYY-MM-DD/data.parquet
    data/canonical/snapshot_date=YYYY-MM-DD/data.parquet

Prints a structured summary at exit. Exits 0 on success, 1 on any
upstream or validation error.
"""

from __future__ import annotations

import sys
from pathlib import Path

# Make the repo root importable so 'pipelines' resolves. This is
# necessary because 'pipelines/' is not part of the installed package
# (only src/orbital/ is), and 'python scripts/...' does not add the
# CWD to sys.path the way pytest does via pyproject.toml.
_REPO_ROOT = Path(__file__).resolve().parent.parent
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))

import argparse  # noqa: E402
import logging  # noqa: E402
from datetime import UTC, datetime  # noqa: E402

import structlog  # noqa: E402
from pipelines.flows.canonical_flow import (  # noqa: E402
    CanonicalFlowResult,
    run_canonical_flow,
)

from orbital.ingest.unoosa import UnoosaIngester  # noqa: E402
from orbital.utils.paths import PROJECT_ROOT  # noqa: E402


def _configure_logging() -> None:
    """Console-friendly structlog output for local runs."""
    structlog.configure(
        processors=[
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.add_log_level,
            structlog.dev.ConsoleRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
    )


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--snapshot-date",
        # Parse the user-provided date as UTC-anchored to avoid wall-clock
        # ambiguity. The pipeline timestamps everything in UTC because
        # all upstream sources (UNOOSA, Celestrak) operate in UTC.
        type=lambda s: datetime.strptime(s, "%Y-%m-%d").replace(tzinfo=UTC).date(),
        default=datetime.now(tz=UTC).date(),
        help="ISO date stamped on outputs, interpreted as UTC (default: today UTC)",
    )
    parser.add_argument(
        "--data-root",
        type=Path,
        default=PROJECT_ROOT / "data",
        help="Project data directory (default: <repo>/data)",
    )
    parser.add_argument(
        "--config",
        type=Path,
        default=PROJECT_ROOT / "configs" / "pipeline.yaml",
        help="Pipeline config YAML (for UnoosaIngester)",
    )
    return parser.parse_args()


def _print_summary(result: CanonicalFlowResult) -> None:
    """Human-readable summary written to stderr after the run completes."""
    print("", file=sys.stderr)
    print("=" * 70, file=sys.stderr)
    print(
        f"Canonical flow complete for snapshot_date={result.snapshot_date}",
        file=sys.stderr,
    )
    print("=" * 70, file=sys.stderr)
    print(f"  UNOOSA rows:               {result.unoosa_rows:>8,}", file=sys.stderr)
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


def main() -> int:
    _configure_logging()
    args = _parse_args()

    if not args.data_root.exists():
        args.data_root.mkdir(parents=True, exist_ok=True)
    if not args.config.exists():
        print(f"ERROR: pipeline config not found at {args.config}", file=sys.stderr)
        return 1

    # Build the UNOOSA scraper from config. Use the same pattern v0.1.1
    # used for its standalone scrape: load config, get ingester, scrape.
    ingester = UnoosaIngester.from_config(args.config)

    try:
        result = run_canonical_flow(
            snapshot_date=args.snapshot_date,
            data_root=args.data_root,
            scrape_unoosa=ingester.scrape,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: canonical flow failed: {exc!r}", file=sys.stderr)
        return 1

    _print_summary(result)
    return 0


if __name__ == "__main__":
    sys.exit(main())
