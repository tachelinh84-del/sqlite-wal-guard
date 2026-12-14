"""Command-line diagnostics and maintenance utilities for SQLite WAL databases."""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
from pathlib import Path
from typing import Optional, Sequence

from .core import WalDatabase
from .metrics import LockMetrics, QueryObserver
from .migrations import MigrationError, SchemaMigrator


def _file_size_or_zero(path: Path) -> int:
    try:
        return path.stat().st_size if path.exists() else 0
    except OSError:
        return 0


def _emit(payload: dict[str, object], *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, sort_keys=True))
    else:
        for key, value in payload.items():
            print(f"{key}: {value}")


def _percentile(sorted_values: list[float], pct: float) -> float:
    if not sorted_values:
        return 0.0
    idx = min(len(sorted_values) - 1, max(0, int(round(pct / 100.0 * (len(sorted_values) - 1)))))
    return sorted_values[idx]


def run_benchmark(
    db_path: Path, *, writers: int, ops: int, slow_threshold_s: float
) -> dict[str, object]:
    """Run real concurrent write transactions against ``db_path`` and report metrics.

    Uses a temporary table that is dropped afterwards, so existing data is untouched.
    """
    if writers < 1 or ops < 1:
        raise ValueError("writers and ops must be >= 1")
    observer = QueryObserver(slow_threshold_s=slow_threshold_s)
    lock_metrics = LockMetrics()
    db = WalDatabase(db_path, observer=observer, lock_metrics=lock_metrics)
    table = f"_swg_benchmark_{os.getpid()}_{int(time.time() * 1000)}"
    with db.write() as conn:
        conn.execute(
            f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, writer INTEGER NOT NULL, payload TEXT NOT NULL);"
        )
    observer.reset()
    lock_metrics.reset()

    latencies: list[float] = []
    lat_lock = threading.Lock()
    errors: list[str] = []

    def worker(writer_id: int) -> None:
        local: list[float] = []
        try:
            for i in range(ops):
                t0 = time.perf_counter()
                with db.write() as conn:
                    conn.execute(
                        f"INSERT INTO {table} (writer, payload) VALUES (?, ?);",
                        (writer_id, f"w{writer_id}-op{i}"),
                    )
                local.append(time.perf_counter() - t0)
        except Exception as exc:  # noqa: BLE001 - reported in payload
            errors.append(f"writer {writer_id}: {exc}")
        with lat_lock:
            latencies.extend(local)

    try:
        started = time.perf_counter()
        threads = [threading.Thread(target=worker, args=(w,)) for w in range(writers)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        elapsed = time.perf_counter() - started
        lock_snap = lock_metrics.snapshot()
        query_snap = observer.snapshot()
        with db.read() as conn:
            rows = int(conn.execute(f"SELECT COUNT(*) FROM {table};").fetchone()[0])
    finally:
        with db.write() as conn:
            conn.execute(f"DROP TABLE IF EXISTS {table};")

    latencies.sort()
    total = writers * ops
    return {
        "ok": not errors and rows == total,
        "writers": writers,
        "ops_per_writer": ops,
        "total_ops": total,
        "rows_written": rows,
        "errors": errors,
        "elapsed_s": round(elapsed, 4),
        "ops_per_s": round(rows / elapsed, 1) if elapsed > 0 else 0.0,
        "latency_ms": {
            "p50": round(_percentile(latencies, 50) * 1000, 3),
            "p95": round(_percentile(latencies, 95) * 1000, 3),
            "max": round((latencies[-1] if latencies else 0.0) * 1000, 3),
        },
        "lock": lock_snap,
        "queries": query_snap,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="sqlite-wal-guard",
        description="Inspect, verify, checkpoint, and back up live SQLite WAL databases.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_stats = sub.add_parser("stats", help="Show main DB, WAL, and SHM file sizes and journal mode.")
    p_stats.add_argument("db_path", help="Path to the SQLite database file.")
    p_stats.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    p_verify = sub.add_parser("verify", help="Run integrity_check (or quick_check) and foreign_key_check.")
    p_verify.add_argument("db_path", help="Path to the SQLite database file.")
    p_verify.add_argument("--quick", action="store_true", help="Use PRAGMA quick_check instead of full integrity_check.")
    p_verify.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    p_ckpt = sub.add_parser("checkpoint", help="Run PRAGMA wal_checkpoint on a live database.")
    p_ckpt.add_argument("db_path", help="Path to the SQLite database file.")
    p_ckpt.add_argument(
        "--mode",
        default="PASSIVE",
        choices=["PASSIVE", "FULL", "RESTART", "TRUNCATE"],
        type=str.upper,
        help="WAL checkpoint mode (default: PASSIVE).",
    )
    p_ckpt.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    p_backup = sub.add_parser("backup", help="Create a consistent online snapshot backup.")
    p_backup.add_argument("db_path", help="Path to the source SQLite database file.")
    p_backup.add_argument("target_path", help="Destination path for the backup snapshot.")
    p_backup.add_argument("--pages", type=int, default=250, help="Pages copied per step (default: 250).")
    p_backup.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    p_migrate = sub.add_parser(
        "migrate",
        help="Apply ordered NNNN_name.sql migrations inside BEGIN IMMEDIATE transactions.",
    )
    p_migrate.add_argument("db_path", help="Path to the SQLite database file (created if missing).")
    p_migrate.add_argument("migrations_dir", help="Directory containing NNNN_name.sql files.")
    p_migrate.add_argument("--target", type=int, default=None, help="Highest version to apply.")
    p_migrate.add_argument("--dry-run", action="store_true", help="List pending migrations without applying them.")
    p_migrate.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    p_bench = sub.add_parser(
        "benchmark",
        help="Run concurrent write transactions and report throughput, latency, and lock contention.",
    )
    p_bench.add_argument("db_path", help="Path to the SQLite database file (created if missing).")
    p_bench.add_argument("--writers", type=int, default=4, help="Concurrent writer threads (default: 4).")
    p_bench.add_argument("--ops", type=int, default=200, help="Write transactions per writer (default: 200).")
    p_bench.add_argument(
        "--slow-ms", type=float, default=50.0, help="Slow statement threshold in milliseconds (default: 50)."
    )
    p_bench.add_argument("--json", action="store_true", dest="as_json", help="Emit JSON output.")

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    db_file = Path(args.db_path)

    if args.command not in ("migrate", "benchmark") and not db_file.exists():
        err = {"ok": False, "error": f"Database file not found: {db_file}"}
        _emit(err, as_json=getattr(args, "as_json", False))
        return 2

    if args.command == "benchmark":
        try:
            payload = run_benchmark(
                db_file, writers=args.writers, ops=args.ops, slow_threshold_s=args.slow_ms / 1000.0
            )
        except ValueError as exc:
            _emit({"ok": False, "error": str(exc)}, as_json=args.as_json)
            return 2
        _emit(payload, as_json=args.as_json)
        return 0 if payload["ok"] else 1

    db = WalDatabase(db_file)

    if args.command == "migrate":
        try:
            migrator = SchemaMigrator.from_directory(db, args.migrations_dir)
            if args.dry_run:
                pending = migrator.pending(args.target)
                payload = {
                    "ok": True,
                    "dry_run": True,
                    "current_version": migrator.current_version(),
                    "pending": [f"{m.version:04d}_{m.name}" for m in pending],
                }
            else:
                applied = migrator.migrate(args.target)
                payload = {
                    "ok": True,
                    "dry_run": False,
                    "applied": [f"{m.version:04d}_{m.name}" for m in applied],
                    "current_version": migrator.current_version(),
                }
        except MigrationError as exc:
            _emit({"ok": False, "error": str(exc)}, as_json=args.as_json)
            return 1
        _emit(payload, as_json=args.as_json)
        return 0

    if args.command == "stats":
        wal_file = Path(f"{db_file}-wal")
        shm_file = Path(f"{db_file}-shm")
        conn = db.connect(readonly=True)
        try:
            journal_mode = str(conn.execute("PRAGMA journal_mode;").fetchone()[0])
            page_size = int(conn.execute("PRAGMA page_size;").fetchone()[0])
            page_count = int(conn.execute("PRAGMA page_count;").fetchone()[0])
        finally:
            conn.close()
        payload = {
            "db_path": str(db_file),
            "journal_mode": journal_mode,
            "page_size_bytes": page_size,
            "page_count": page_count,
            "db_size_bytes": _file_size_or_zero(db_file),
            "wal_size_bytes": _file_size_or_zero(wal_file),
            "shm_size_bytes": _file_size_or_zero(shm_file),
        }
        _emit(payload, as_json=args.as_json)
        return 0

    if args.command == "verify":
        report = db.verify_integrity(quick=args.quick)
        payload = {
            "db_path": str(db_file),
            "ok": report.ok,
            "messages": list(report.messages),
            "foreign_key_violations": report.foreign_key_violations,
            "wal_pages_log": report.wal_pages_log,
            "wal_pages_checkpointed": report.wal_pages_checkpointed,
        }
        _emit(payload, as_json=args.as_json)
        return 0 if report.ok else 1

    if args.command == "checkpoint":
        log_pages, ckpt_pages = db.checkpoint(args.mode)
        payload = {
            "db_path": str(db_file),
            "mode": args.mode,
            "wal_pages_log": log_pages,
            "wal_pages_checkpointed": ckpt_pages,
        }
        _emit(payload, as_json=args.as_json)
        return 0

    if args.command == "backup":
        out = db.online_backup(args.target_path, pages_per_step=args.pages)
        backup_report = WalDatabase(out).verify_integrity(quick=True)
        payload = {
            "source_db": str(db_file),
            "backup_db": str(out),
            "backup_size_bytes": _file_size_or_zero(out),
            "integrity_ok": backup_report.ok,
        }
        _emit(payload, as_json=args.as_json)
        return 0 if backup_report.ok else 1

    return 2


if __name__ == "__main__":
    sys.exit(main())
