from __future__ import annotations
import argparse
import os
import subprocess
import sys
import time
from pathlib import Path

PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
if PROJECT_ROOT not in sys.path:
    sys.path.insert(0, PROJECT_ROOT)
from backend.data.run_scrapers import PARTIAL_FAILURE_EXIT_CODE, find_scraper_scripts

SCRIPTS = [
    "run_scrapers.py",
    "categorize_products.py",
    "extract_features.py",
    "group_products.py",
]


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Run the full CenaPlus data pipeline.")
    p.add_argument(
        "--force-scrape",
        action="store_true",
        help="Ignore per-market freshness markers",
    )
    p.add_argument(
        "--allow-insecure-ssl",
        nargs="?",
        const="1",
        default=None,
        metavar="MARKETS",
        help="Accept invalid TLS certs on SSLError",
    )
    args = p.parse_args(argv)
    data_dir = Path(__file__).parent.resolve()
    failed = []
    warnings = []
    num_scrapers = len(find_scraper_scripts(data_dir / "scrapers"))
    for script in SCRIPTS:
        path = data_dir / script
        if not path.exists():
            print(f"Script not found: {path}")
            failed.append(script)
            continue
        print(f"\nRunning {script}...")
        start = time.perf_counter()
        cmd = [sys.executable, str(path)]
        if script == "run_scrapers.py":
            if num_scrapers > 0:
                cmd += ["--parallel", str(num_scrapers)]
            cmd += ["--no-refresh"]
            if args.force_scrape:
                cmd += ["--force"]
            if args.allow_insecure_ssl is not None:
                cmd += ["--allow-insecure-ssl", args.allow_insecure_ssl]
        elif script == "group_products.py":
            cmd += ["--apply"]
        rc = subprocess.run(
            cmd, cwd=str(data_dir), env=dict(os.environ, PYTHONPATH=PROJECT_ROOT)
        ).returncode
        elapsed = round(time.perf_counter() - start, 2)
        if script == "run_scrapers.py" and rc == PARTIAL_FAILURE_EXIT_CODE:
            print(
                f"{script} finished with partial failures after {elapsed}s; continuing."
            )
            warnings.append(script)
            continue
        if rc != 0:
            print(f"{script} failed (exit code {rc}) after {elapsed}s")
            failed.append(script)
            break
        print(f"{script} completed in {elapsed}s")
    if failed:
        print(f"Pipeline stopped. Failed: {', '.join(failed)}")
        return 1
    print(
        f"Pipeline completed with partial warnings: {', '.join(warnings)}"
        if warnings
        else "Pipeline completed."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
