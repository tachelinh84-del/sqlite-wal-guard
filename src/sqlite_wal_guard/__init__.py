"""sqlite_wal_guard: Safe concurrent SQLite WAL management for Python."""

from .aio import AsyncWalDatabase, open_async_wal
from .core import (
    IntegrityReport,
    WalConfig,
    WalDatabase,
    retry_on_locked,
)
from .metrics import LockMetrics, QueryObserver, SlowQuery
from .migrations import AppliedMigration, Migration, MigrationError, SchemaMigrator

__all__ = [
    "AppliedMigration",
    "AsyncWalDatabase",
    "IntegrityReport",
    "LockMetrics",
    "Migration",
    "MigrationError",
    "QueryObserver",
    "SchemaMigrator",
    "SlowQuery",
    "WalConfig",
    "WalDatabase",
    "open_async_wal",
    "retry_on_locked",
]

__version__ = "0.4.0"
