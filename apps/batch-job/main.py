"""Batch entrypoint: vendor bars -> Parquet bronze -> signals/opportunities."""

from __future__ import annotations

import argparse
import sys
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

from market_intel_ingestion.batch.analytics import run_batch_compute
from market_intel_ingestion.batch.job import run_batch_ingestion
from market_intel_ingestion.batch.sources import SyntheticSource, YFinanceSource
from market_intel_ingestion.common.config import BatchConfig
from market_intel_ingestion.common.logging_config import configure_logging


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Batch ingestion and Stage 3 analytics")
    parser.add_argument(
        "--symbols",
        default="AAPL,MSFT",
        help="Comma-separated symbols (default: AAPL,MSFT)",
    )
    parser.add_argument("--start", type=date.fromisoformat, default=None)
    parser.add_argument("--end", type=date.fromisoformat, default=None)
    parser.add_argument(
        "--source",
        choices=["synthetic", "yfinance"],
        default="synthetic",
        help="Bar source (default: synthetic, no network)",
    )
    parser.add_argument("--bronze-root", default=None)
    parser.add_argument(
        "--with-analytics",
        action="store_true",
        help="After ingestion, run shared quant operators over bronze Parquet",
    )
    parser.add_argument(
        "--watermark-us",
        type=int,
        default=None,
        help="Explicit watermark for analytics (default: max event time - lateness)",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    today = date.today()
    start = args.start or (today - timedelta(days=7))
    end = args.end or today
    symbols = [s for s in args.symbols.split(",") if s.strip()]

    config = BatchConfig.from_env()
    if args.bronze_root:
        config = replace(config, bronze_root=Path(args.bronze_root))
    logger = configure_logging(config.log_level)

    source = SyntheticSource() if args.source == "synthetic" else YFinanceSource()
    summary = run_batch_ingestion(
        symbols,
        start,
        end,
        config=config,
        source=source,
        source_name=args.source,
        logger=logger,
    )
    for error in summary.errors:
        print(f"ERROR {error}", file=sys.stderr)
    print(
        f"run_id={summary.run_id} records={summary.records_written} "
        f"partitions={summary.partitions_written} errors={len(summary.errors)}"
    )

    if args.with_analytics:
        analytics = run_batch_compute(
            config=config,
            watermark_us=args.watermark_us,
            logger=logger,
        )
        print(
            f"signals={analytics.signals_written} "
            f"opportunities={analytics.opportunities_written} "
            f"watermark_us={analytics.watermark_us} "
            f"files={len(analytics.files)}"
        )
    return 0 if not summary.errors else 1


if __name__ == "__main__":
    raise SystemExit(main())
