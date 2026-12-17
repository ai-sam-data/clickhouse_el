from __future__ import annotations

import argparse
from pathlib import Path

from .core import load_config, run


def main() -> None:
    parser = argparse.ArgumentParser(description="MSSQL -> Parquet -> ClickHouse EL pipeline")
    parser.add_argument("--config", type=Path, default=Path("config/pipeline.yml"))
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args()
    run(load_config(args.config), dry_run=args.dry_run)


if __name__ == "__main__":
    main()
