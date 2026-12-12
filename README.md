# sqlite-wal-guard

[![CI](https://github.com/tachelinh84-del/sqlite-wal-guard/actions/workflows/ci.yml/badge.svg)](https://github.com/tachelinh84-del/sqlite-wal-guard/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)
[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-3776AB.svg)](pyproject.toml)

Zero-dependency Python primitives, `asyncio` adapter, and CLI diagnostics for running SQLite in `WAL` (Write-Ahead Logging) mode under real multi-thread / multi-process contention without spurious `sqlite3.OperationalError: database is locked` crashes or corrupt file-copy backups.

## Why This Exists

Python's built-in `sqlite3` module ships with conservative defaults (`DELETE` rollback journal, implicit `BEGIN DEFERRED` write upgrades that fail immediately on lock contention without waiting for `busy_timeout`, `foreign_keys = OFF`, and unbounded WAL growth when readers hold snapshots). Developers building local-first services, FastAPI backends, CLI tools, and background workers repeatedly hit three failure modes:

1. **Deadlock-like `SQLITE_BUSY` upgrades**: Two connections start a `DEFERRED` transaction by reading, then both try to `INSERT`/`UPDATE`. SQLite cannot wait on `busy_timeout` during a read-to-write upgrade and fails immediately.
2. **Unsafe file backups**: Copying `.sqlite3` with `shutil.copy2()` while `.sqlite3-wal` has uncheckpointed frames produces truncated or inconsistent snapshots.
3. **Unchecked WAL bloat & silent corruption**: Long-lived workers accumulate large `-wal` files unless `journal_size_limit` and periodic `wal_checkpoint` calls are enforced.

`sqlite-wal-guard` solves all three using only the Python standard library.

## Installation

```bash
pip install git+https://github.com/tachelinh84-del/sqlite-wal-guard.git
```

Or from a downloaded release wheel:

```bash
pip install sqlite_wal_guard-0.2.0-py3-none-any.whl
```

## Synchronous Quickstart

```python
from sqlite_wal_guard import WalConfig, WalDatabase

db = WalDatabase(
    "state/worker.sqlite3",
    WalConfig(
        busy_timeout_ms=5000,
        synchronous="NORMAL",
        foreign_keys=True,
        cache_size_kib=16384,
    ),
)

# Immediate write transaction (acquires write lock upfront + jittered retry on contention)
with db.write() as conn:
    conn.execute(
        "CREATE TABLE IF NOT EXISTS jobs (id INTEGER PRIMARY KEY, status TEXT NOT NULL);"
    )
    conn.execute("INSERT INTO jobs (status) VALUES (?);", ("queued",))

# Non-blocking concurrent read snapshot
with db.read() as conn:
    rows = conn.execute("SELECT id, status FROM jobs;").fetchall()

# Atomic online snapshot backup (safe while writers are active)
db.online_backup("backups/worker-snapshot.sqlite3")

# Page, index, and foreign-key audit
report = db.verify_integrity()
assert report.ok
```

## Asyncio / FastAPI Quickstart (`AsyncWalDatabase`)

`AsyncWalDatabase` offloads blocking SQLite disk I/O and write-lock acquisition onto a bounded worker pool so `asyncio` event loops remain non-blocking:

```python
import asyncio
from sqlite_wal_guard import open_async_wal

async def main() -> None:
    async with open_async_wal("state/async_app.sqlite3", max_workers=4) as db:
        await db.execute_write(
            "CREATE TABLE IF NOT EXISTS events (id INTEGER PRIMARY KEY, kind TEXT NOT NULL);"
        )
        await db.execute_write("INSERT INTO events (kind) VALUES (?);", ("signup",))

        rows = await db.fetch_all("SELECT id, kind FROM events;")
        print(rows)

        report = await db.verify_integrity(quick=True)
        assert report.ok

asyncio.run(main())
```

## CLI Diagnostics (`sqlite-wal-guard`)

Inspect WAL file growth, verify B-tree and foreign-key integrity, trigger checkpoints, or capture online backups from cron jobs and healthcheck scripts:

```bash
# Show DB, WAL, and SHM byte sizes + journal mode as JSON
sqlite-wal-guard stats state/worker.sqlite3 --json

# Run full integrity_check + foreign_key_check (exits non-zero on corruption)
sqlite-wal-guard verify state/worker.sqlite3 --json

# Truncate the WAL file back to zero bytes when idle
sqlite-wal-guard checkpoint state/worker.sqlite3 --mode TRUNCATE --json

# Take an atomic online backup while the application is running
sqlite-wal-guard backup state/worker.sqlite3 backups/nightly.sqlite3 --json
```

## Running Tests

```bash
python -m unittest discover -s tests -v
```

## License

Released under the [MIT License](LICENSE). See [CHANGELOG.md](CHANGELOG.md) and [CONTRIBUTING.md](CONTRIBUTING.md) for release history and development guidelines.
