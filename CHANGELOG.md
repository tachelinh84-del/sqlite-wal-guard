# Changelog

All notable changes to `sqlite-wal-guard` are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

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
