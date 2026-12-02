from __future__ import annotations
import argparse
import json
import os
import sys
import subprocess
import threading
import time
from pathlib import Path
from datetime import datetime
from typing import List, Dict, Any

PROJECT_ROOT = str(Path(__file__).resolve().parents[2])
PARTIAL_FAILURE_EXIT_CODE = 3
DEFAULT_TIMEOUT_SECONDS = 900  # 15 minutes per scraper safety net


def timestamp() -> str:
    return datetime.now().strftime("%Y%m%d-%H%M%S")


def find_scraper_scripts(scraper_dir: Path) -> List[Path]:
    scripts = sorted(scraper_dir.glob("*_scraper.py"), key=lambda p: p.name.lower())
    return scripts


def run_script(
    script_path: Path,
    logs_dir: Path,
    stream: bool = True,
    force: bool = False,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    allow_insecure_ssl: str | None = None,
) -> Dict[str, Any]:
    start = time.perf_counter()
    log_path = logs_dir / f"{script_path.stem}-{timestamp()}.log"
    logs_dir.mkdir(parents=True, exist_ok=True)

    result: Dict[str, Any] = {
        "script": str(script_path),
        "name": script_path.name,
        "start": datetime.now().isoformat(timespec="seconds"),
        "end": None,
        "duration_seconds": None,
        "exit_code": None,
        "status": None,
        "log_file": str(log_path),
    }

    with open(log_path, "w", encoding="utf-8", errors="replace") as log:
        header = (
            f"=== Running {script_path.name} ===\n"
            f"Started: {result['start']}\n"
            f"CWD: {script_path.parent}\n"
            f"Python: {sys.executable}\n"
            f"===============================\n"
        )
        log.write(header)
        log.flush()

        env = os.environ.copy()
        env["PYTHONPATH"] = os.pathsep.join([PROJECT_ROOT, str(script_path.parent)])
        env["PYTHONIOENCODING"] = "utf-8"
        # Refresh materialized views once after all scrapers finish so parallel
        # workers do not contend on REFRESH MATERIALIZED VIEW locks.
        env["CENAPLUS_SKIP_VIEW_REFRESH"] = "1"
        if force:
            env["CENAPLUS_FORCE_SCRAPE"] = "1"
        if allow_insecure_ssl is not None:
            env["CENAPLUS_ALLOW_INSECURE_SSL"] = allow_insecure_ssl

        timed_out = threading.Event()
        timer: threading.Timer | None = None
        proc: subprocess.Popen | None = None
        try:
            proc = subprocess.Popen(
                [sys.executable, str(script_path)],
                cwd=str(script_path.parent),
                env=env,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                encoding="utf-8",
                errors="replace",
            )
            if timeout_seconds and timeout_seconds > 0:
                def _kill_stuck():
                    timed_out.set()
                    try:
                        proc.kill()
                    except OSError:
                        pass

                timer = threading.Timer(timeout_seconds, _kill_stuck)
                timer.daemon = True
                timer.start()

            assert proc.stdout is not None
            for line in proc.stdout:
                log.write(line)
                if stream:
                    print(f"[{script_path.name}] {line}", end="")
            proc.wait()
            if timed_out.is_set():
                exit_code = 124
                msg = f"TIMEOUT: killed {script_path.name} after {timeout_seconds}s\n"
                log.write(msg)
                if stream:
                    print(f"[{script_path.name}] {msg}", end="")
            else:
                exit_code = proc.returncode
        except Exception as e:
            exit_code = 1
            err = f"Exception while running {script_path.name}: {e}\n"
            log.write(err)
            if stream:
                print(f"[{script_path.name}] {err}", end="")
        finally:
            if timer is not None:
                timer.cancel()
            if proc is not None and proc.stdout is not None:
                proc.stdout.close()

    end = time.perf_counter()
    duration = round(end - start, 2)

    result["end"] = datetime.now().isoformat(timespec="seconds")
    result["duration_seconds"] = duration
    result["exit_code"] = exit_code
    result["status"] = "timeout" if timed_out.is_set() else ("passed" if exit_code == 0 else "failed")
    return result


def run_parallel(
    scripts: List[Path],
    logs_dir: Path,
    max_workers: int,
    force: bool = False,
    timeout_seconds: int = DEFAULT_TIMEOUT_SECONDS,
    allow_insecure_ssl: str | None = None,
) -> List[Dict[str, Any]]:
    from concurrent.futures import ThreadPoolExecutor, as_completed

    results: List[Dict[str, Any]] = []
    print(f"Running {len(scripts)} scripts in parallel with {max_workers} workers...")

    def _runner(p: Path) -> Dict[str, Any]:
        return run_script(
            p,
            logs_dir,
            stream=False,
            force=force,
            timeout_seconds=timeout_seconds,
            allow_insecure_ssl=allow_insecure_ssl,
        )

    with ThreadPoolExecutor(max_workers=max_workers) as ex:
        fut_to_script = {ex.submit(_runner, p): p for p in scripts}
        for fut in as_completed(fut_to_script):
            p = fut_to_script[fut]
            try:
                res = fut.result()
            except Exception as e:
                res = {
                    "script": str(p),
                    "name": p.name,
                    "start": None,
                    "end": None,
                    "duration_seconds": None,
                    "exit_code": 1,
                    "status": "failed",
                    "error": str(e),
                    "log_file": str((logs_dir / f"{p.stem}-{timestamp()}.log")),
                }
            results.append(res)
            print(f"Finished {p.name}: {res['status']} in {res.get('duration_seconds')}s")
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Run all scraper scripts with logging and summary.")
    parser.add_argument("--scrapers-dir", default=str(Path(__file__).parent / "scrapers"), help="Path to scrapers folder")
    parser.add_argument("--logs-dir", default=str(Path(__file__).parent / "logs"), help="Where to store logs")
    parser.add_argument("--parallel", type=int, default=0, help="Run in parallel with N workers (0 = sequential)")
    parser.add_argument("--dry-run", action="store_true", help="List scripts without executing")
    parser.add_argument("--no-refresh", action="store_true", help="Skip refreshing API materialized views after scraping")
    parser.add_argument("--force", action="store_true", help="Ignore source freshness markers and scrape every market")
    parser.add_argument(
        "--allow-insecure-ssl",
        nargs="?",
        const="1",
        default=None,
        metavar="MARKETS",
        help=(
            "Accept expired/invalid TLS certificates and continue when SSLError is caught. "
            "Pass without a value for all markets, or a comma-separated list (e.g. stokomak,elida,zito)."
        ),
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_TIMEOUT_SECONDS,
        help="Max seconds per scraper before killing it (0 = no limit)",
    )
    args = parser.parse_args()

    scraper_dir = Path(args.scrapers_dir).resolve()
    logs_dir = Path(args.logs_dir).resolve()

    if not scraper_dir.exists():
        print(f"Scraper directory not found: {scraper_dir}")
        return 2

    scripts = find_scraper_scripts(scraper_dir)
    if not scripts:
        print("No scraper scripts found.")
        return 1

    print("Discovered scripts (execution order):")
    for p in scripts:
        print(f" - {p.name}")

    if args.dry_run:
        print("Dry-run mode: not executing any scripts.")
        return 0

    summary: List[Dict[str, Any]] = []

    if args.parallel and args.parallel > 1:
        summary = run_parallel(
            scripts,
            logs_dir,
            max_workers=args.parallel,
            force=args.force,
            timeout_seconds=args.timeout,
            allow_insecure_ssl=args.allow_insecure_ssl,
        )
    else:
        print("Running sequentially...")
        for p in scripts:
            res = run_script(
                p,
                logs_dir,
                stream=True,
                force=args.force,
                timeout_seconds=args.timeout,
                allow_insecure_ssl=args.allow_insecure_ssl,
            )
            summary.append(res)
            print(f"--> {p.name}: {res['status']} in {res['duration_seconds']}s (log: {res['log_file']})")

    run_id = timestamp()
    summary_path = logs_dir / f"run_summary-{run_id}.json"
    logs_dir.mkdir(parents=True, exist_ok=True)
    with open(summary_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)

    passed = sum(1 for r in summary if r["status"] == "passed")
    failed = len(summary) - passed
    total_time = round(sum((r.get("duration_seconds") or 0) for r in summary), 2)

    print("\n=== Summary ===")
    for r in summary:
        print(f"{r['name']:<25} {r['status']:<6} {r['duration_seconds']!s:>6}s  log: {r['log_file']}")
    print(f"Total: {len(summary)}, Passed: {passed}, Failed: {failed}, Accumulated time: {total_time}s")
    print(f"Summary file: {summary_path}")

    if passed > 0 and not args.no_refresh:
        from backend.data.db_utils import connect_to_db, refresh_read_views

        conn = connect_to_db()
        try:
            refresh_read_views(conn)
        finally:
            conn.close()

    if failed == 0:
        return 0
    if passed > 0:
        return PARTIAL_FAILURE_EXIT_CODE
    return 1


if __name__ == "__main__":
    sys.exit(main())
