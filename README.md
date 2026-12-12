# sqlite-wal-guard

Zero-dependency Python primitives for running SQLite in `WAL` (Write-Ahead Logging) mode under real multi-thread / multi-process contention without spurious `sqlite3.OperationalError: database is locked` crashes or corrupt file-copy backups.

## Why This Exists

Python's built-in `sqlite3` module ships with conservative defaults (`DELETE` rollback journal, implicit `BEGIN DEFERRED` write upgrades that fail immediately on lock contention without waiting for `busy_timeout`, `foreign_keys = OFF`, and unbounded WAL growth when readers hold snapshots). Developers building local-first services, CLI tools, task queues, and background workers repeatedly hit three failure modes:

1. **Deadlock-like `SQLITE_BUSY` upgrades**: Two connections start a `DEFERRED` transaction by reading, then both try to `INSERT`/`UPDATE`. SQLite cannot wait on `busy_timeout` during a read-to-write upgrade and fails immediately.
2. **Unsafe file backups**: Copying `.sqlite3` with `shutil.copy2()` while `.sqlite3-wal` has uncheckpointed frames produces truncated or inconsistent snapshots.
3. **Unchecked WAL bloat & silent corruption**: Long-lived workers accumulate large `-wal` files unless `journal_size_limit` and periodic `wal_checkpoint` calls are enforced.

`sqlite-wal-guard` solves all three using only the Python standard library.

## Installation

```bash
pip install .
```

## Quickstart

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
db.online_backup("backups/worker-2026.sqlite3")

# Page, index, and foreign-key audit
report = db.verify_integrity()
assert report.ok
```

## Running Tests

```bash
python -m unittest discover -s tests -v
```

## License

Released under the [MIT License](LICENSE).
