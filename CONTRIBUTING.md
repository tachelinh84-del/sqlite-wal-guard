# Contributing to sqlite-wal-guard

Thank you for helping make local-first SQLite deployments in Python safer and more predictable.

## Design Principles

1. **Zero external runtime dependencies**: Everything in `src/sqlite_wal_guard/` must rely solely on the Python standard library (`sqlite3`, `asyncio`, `concurrent.futures`, `argparse`, `pathlib`).
2. **Real SQLite file tests only**: Tests in `tests/` must exercise real on-disk `.sqlite3` and `-wal` files under multi-thread / `asyncio` concurrency rather than mocking `sqlite3.Connection`.
3. **Deterministic locking**: Write helpers must acquire `BEGIN IMMEDIATE` upfront so SQLite never fails mid-transaction on a `DEFERRED` read-to-write upgrade.

## Local Development Setup

```bash
python -m pip install --upgrade pip setuptools build
pip install -e .
python -m unittest discover -s tests -v
sqlite-wal-guard --help
```

## Building Distribution Artifacts

```bash
python -m build
```
