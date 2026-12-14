# Changelog

All notable changes to `sqlite-wal-guard` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.4.0] - 2026-12-14

### Added
- `QueryObserver` (`sqlite_wal_guard.metrics`): thread-safe statement timing with a slow-statement log (`slow_threshold_s`, optional `max_slow_entries`), skipping internal PRAGMA/BEGIN/COMMIT statements unless `include_control_statements=True`.
- `LockMetrics`: counts `BEGIN IMMEDIATE` write-lock acquisitions, contended acquisitions, and total/average/max lock wait time.
- `WalDatabase(..., observer=..., lock_metrics=...)` and the same keyword arguments on `AsyncWalDatabase`. Both are optional; existing code is unaffected.
- `sqlite-wal-guard benchmark <db> [--writers N] [--ops N] [--slow-ms MS] [--json]`: runs real concurrent write transactions in a temporary table (dropped afterwards) and reports throughput, p50/p95/max latency, lock contention, and slow statements.

## [0.3.0] - 2026-12-13

### Added
- `SchemaMigrator` and `Migration` (`sqlite_wal_guard.migrations`): forward-only schema migrations applied in version order, one `BEGIN IMMEDIATE` transaction per migration, recorded in a `_schema_migrations` table with SHA-256 checksums.
- Tamper detection: editing an already-applied migration raises `MigrationError` instead of silently diverging schemas.
- Safe concurrent startup: multiple threads or processes running the migrator apply each version exactly once.
- Statement splitter built on `sqlite3.complete_statement`, preserving semicolons inside string literals and `CREATE TRIGGER ... BEGIN ... END;` bodies.
- `sqlite-wal-guard migrate <db> <dir> [--target N] [--dry-run] [--json]` CLI command loading `NNNN_name.sql` files; creates the database if it does not exist.

### Fixed
- `WalDatabase.connect()` could raise `database is locked` when several connections opened a brand-new database at the same moment, because SQLite may reject the switch to WAL without honoring `busy_timeout`. The switch is now skipped when the file is already in WAL mode and retried with jittered backoff otherwise.
- Connections are now closed if pragma setup fails, instead of leaking an open file handle.

## [0.2.0] - 2026-12-12

### Added
- `AsyncWalDatabase` and `open_async_wal` (`sqlite_wal_guard.aio`) offloading SQLite WAL read/write transactions, checkpoints, online backups, and integrity audits onto a bounded worker thread pool for `asyncio` applications (FastAPI, aiohttp, background workers).
- `sqlite-wal-guard` CLI entry point (`python -m sqlite_wal_guard`) with `stats`, `verify`, `checkpoint`, and `backup` subcommands plus `--json` output for automated health checks and cron jobs.
- PEP 561 `py.typed` marker for static type checkers (`mypy`, `pyright`).
- Cross-platform GitHub Actions CI matrix testing Ubuntu, Windows, and macOS across Python 3.10–3.13, plus source/wheel package build verification.

## [0.1.0] - 2026-12-12

### Added
- `WalDatabase` connection manager enforcing `journal_mode = WAL`, `BEGIN IMMEDIATE` write transactions, `foreign_keys = ON`, `busy_timeout`, `wal_autocheckpoint`, and `journal_size_limit`.
- `retry_on_locked` decorator with exponential backoff and random jitter for transient SQLite lock contention.
- Safe online snapshot backups (`online_backup`) via SQLite's incremental backup API with atomic `.tmp` rename.
- Full and quick B-tree, page, and foreign-key integrity audits (`verify_integrity`).
