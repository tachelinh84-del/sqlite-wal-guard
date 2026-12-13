"""Command-line diagnostics and maintenance utilities for SQLite WAL databases."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Optional, Sequence

from .core import WalDatabase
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

    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    db_file = Path(args.db_path)

    if args.command != "migrate" and not db_file.exists():
        err = {"ok": False, "error": f"Database file not found: {db_file}"}
        _emit(err, as_json=getattr(args, "as_json", False))
        return 2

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
