"""Core primitives for concurrent SQLite WAL access, online snapshots, and integrity checks."""

from __future__ import annotations

import functools
import random
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Iterator, Optional, Sequence, TypeVar, Union

from .metrics import LockMetrics, ObservedConnection, QueryObserver

T = TypeVar("T")
PathLike = Union[str, Path]

_LOCKED_SUBSTRINGS = (
    "database is locked",
    "database table is locked",
    "database schema is locked",
    "busy",
)


def _is_lock_error(exc: sqlite3.OperationalError) -> bool:
    msg = str(exc).lower()
    return any(token in msg for token in _LOCKED_SUBSTRINGS)


@dataclass(frozen=True)
class WalConfig:
    """Configuration applied to every connection opened by WalDatabase."""

    busy_timeout_ms: int = 5000
    synchronous: str = "NORMAL"
    foreign_keys: bool = True
    cache_size_kib: int = 16384
    wal_autocheckpoint: int = 1000
    journal_size_limit_bytes: int = 67_108_864  # 64 MiB

    def validate(self) -> None:
        if self.busy_timeout_ms < 0:
            raise ValueError("busy_timeout_ms must be >= 0")
        if self.synchronous.upper() not in {"OFF", "NORMAL", "FULL", "EXTRA"}:
            raise ValueError(f"Unsupported synchronous mode: {self.synchronous!r}")
        if self.cache_size_kib <= 0:
            raise ValueError("cache_size_kib must be > 0")
        if self.wal_autocheckpoint < 0:
            raise ValueError("wal_autocheckpoint must be >= 0")


@dataclass(frozen=True)
class IntegrityReport:
    """Result of an online PRAGMA quick_check / integrity_check and foreign_key_check."""

    ok: bool
    messages: tuple[str, ...]
    foreign_key_violations: int
    wal_pages_log: int
    wal_pages_checkpointed: int


def retry_on_locked(
    *,
    max_attempts: int = 6,
    base_delay_s: float = 0.02,
    max_delay_s: float = 0.5,
    jitter_ratio: float = 0.35,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """Retry a callable when SQLite raises OperationalError due to transient lock contention."""
    if max_attempts < 1:
        raise ValueError("max_attempts must be >= 1")

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapper(*args, **kwargs) -> T:
            attempt = 0
            while True:
                attempt += 1
                try:
                    return fn(*args, **kwargs)
                except sqlite3.OperationalError as exc:
                    if attempt >= max_attempts or not _is_lock_error(exc):
                        raise
                    exp_delay = min(max_delay_s, base_delay_s * (2 ** (attempt - 1)))
                    jitter = random.uniform(1.0 - jitter_ratio, 1.0 + jitter_ratio)
                    time.sleep(max(0.001, exp_delay * jitter))

        return wrapper

    return decorator


class WalDatabase:
    """Manages SQLite connections with production WAL pragmas, immediate write transactions,
    online snapshot backups, and integrity audits."""

    def __init__(
        self,
        db_path: PathLike,
        config: Optional[WalConfig] = None,
        *,
        observer: Optional[QueryObserver] = None,
        lock_metrics: Optional[LockMetrics] = None,
    ) -> None:
        self.db_path = Path(db_path)
        self.config = config or WalConfig()
        self.config.validate()
        self.observer = observer
        self.lock_metrics = lock_metrics
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

    def connect(self, *, readonly: bool = False) -> sqlite3.Connection:
        """Open a new sqlite3.Connection configured with WAL pragmas and Row factory."""
        factory = ObservedConnection if self.observer is not None else sqlite3.Connection
        if readonly:
            uri = f"{self.db_path.resolve().as_uri()}?mode=ro"
            conn = sqlite3.connect(
                uri,
                uri=True,
                timeout=self.config.busy_timeout_ms / 1000.0,
                isolation_level=None,
                factory=factory,
            )
        else:
            conn = sqlite3.connect(
                str(self.db_path),
                timeout=self.config.busy_timeout_ms / 1000.0,
                isolation_level=None,
                factory=factory,
            )
        if isinstance(conn, ObservedConnection):
            conn.swg_observer = self.observer
        conn.row_factory = sqlite3.Row
        try:
            self._apply_pragmas(conn, readonly=readonly)
        except BaseException:
            conn.close()
            raise
        return conn

    def _apply_pragmas(self, conn: sqlite3.Connection, *, readonly: bool) -> None:
        conn.execute(f"PRAGMA busy_timeout = {int(self.config.busy_timeout_ms)};")
        conn.execute(f"PRAGMA cache_size = -{int(self.config.cache_size_kib)};")
        conn.execute(
            f"PRAGMA foreign_keys = {'ON' if self.config.foreign_keys else 'OFF'};"
        )
        if not readonly:
            self._ensure_wal(conn)
            conn.execute(f"PRAGMA synchronous = {self.config.synchronous.upper()};")
            conn.execute(
                f"PRAGMA wal_autocheckpoint = {int(self.config.wal_autocheckpoint)};"
            )
            conn.execute(
                f"PRAGMA journal_size_limit = {int(self.config.journal_size_limit_bytes)};"
            )

    @retry_on_locked(max_attempts=12, base_delay_s=0.01, max_delay_s=0.25)
    def _ensure_wal(self, conn: sqlite3.Connection) -> None:
        """Switch to WAL only when needed, retrying the switch under lock contention.

        SQLite can reject a journal-mode change with SQLITE_BUSY without consulting
        busy_timeout when several connections open a brand-new database at once.
        """
        current = conn.execute("PRAGMA journal_mode;").fetchone()
        if current is not None and str(current[0]).lower() == "wal":
            return
        mode_row = conn.execute("PRAGMA journal_mode = WAL;").fetchone()
        if mode_row is None or str(mode_row[0]).lower() != "wal":
            raise sqlite3.OperationalError(
                f"Failed to enable WAL journal_mode on {self.db_path}"
            )

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """Context manager yielding a read transaction without blocking concurrent writers."""
        conn = self.connect(readonly=False)
        try:
            conn.execute("BEGIN DEFERRED;")
            try:
                yield conn
            finally:
                conn.execute("COMMIT;")
        finally:
            conn.close()

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """Context manager acquiring a BEGIN IMMEDIATE write transaction immediately to avoid
        mid-transaction SQLITE_BUSY upgrades."""
        conn = self.connect(readonly=False)
        try:
            start = time.perf_counter()
            self._begin_immediate(conn)
            if self.lock_metrics is not None:
                self.lock_metrics.record(time.perf_counter() - start)
            try:
                yield conn
                conn.execute("COMMIT;")
            except BaseException:
                if conn.in_transaction:
                    conn.execute("ROLLBACK;")
                raise
        finally:
            conn.close()

    @staticmethod
    @retry_on_locked(max_attempts=8, base_delay_s=0.015, max_delay_s=0.35)
    def _begin_immediate(conn: sqlite3.Connection) -> None:
        conn.execute("BEGIN IMMEDIATE;")

    def execute_write(
        self, sql: str, parameters: Sequence[object] = ()
    ) -> int:
        """Execute a single write statement inside a retried BEGIN IMMEDIATE transaction
        and return cursor.rowcount."""
        @retry_on_locked(max_attempts=8, base_delay_s=0.015, max_delay_s=0.35)
        def _run() -> int:
            with self.write() as conn:
                cur = conn.execute(sql, parameters)
                return cur.rowcount

        return _run()

    def checkpoint(self, mode: str = "PASSIVE") -> tuple[int, int]:
        """Run PRAGMA wal_checkpoint(mode) and return (log_pages, checkpointed_pages)."""
        normalized = mode.upper()
        if normalized not in {"PASSIVE", "FULL", "RESTART", "TRUNCATE"}:
            raise ValueError(f"Unsupported checkpoint mode: {mode!r}")
        conn = self.connect(readonly=False)
        try:
            row = conn.execute(f"PRAGMA wal_checkpoint({normalized});").fetchone()
            if row is None:
                return (0, 0)
            return (int(row[1]), int(row[2]))
        finally:
            conn.close()

    def online_backup(
        self,
        target_path: PathLike,
        *,
        pages_per_step: int = 250,
        sleep_between_steps_s: float = 0.01,
    ) -> Path:
        """Create a consistent online snapshot backup using SQLite's backup API while
        readers and writers remain active."""
        dest_file = Path(target_path)
        dest_file.parent.mkdir(parents=True, exist_ok=True)
        temp_file = dest_file.with_suffix(dest_file.suffix + ".tmp")
        if temp_file.exists():
            temp_file.unlink()

        src_conn = self.connect(readonly=False)
        dst_conn = sqlite3.connect(str(temp_file))
        try:
            src_conn.backup(
                dst_conn,
                pages=pages_per_step,
                sleep=sleep_between_steps_s,
            )
            dst_conn.execute("PRAGMA journal_mode = DELETE;")
        finally:
            dst_conn.close()
            src_conn.close()

        temp_file.replace(dest_file)
        return dest_file

    def verify_integrity(self, *, quick: bool = False) -> IntegrityReport:
        """Verify database pages, B-tree indices, foreign keys, and current WAL frame counts."""
        pragma_name = "quick_check" if quick else "integrity_check"
        conn = self.connect(readonly=False)
        try:
            rows = conn.execute(f"PRAGMA {pragma_name};").fetchall()
            messages = tuple(str(r[0]) for r in rows)
            fk_rows = conn.execute("PRAGMA foreign_key_check;").fetchall()
            wal_row = conn.execute("PRAGMA wal_checkpoint(PASSIVE);").fetchone()
            log_pages = int(wal_row[1]) if wal_row is not None else 0
            ckpt_pages = int(wal_row[2]) if wal_row is not None else 0
            ok = messages == ("ok",) and len(fk_rows) == 0
            return IntegrityReport(
                ok=ok,
                messages=messages,
                foreign_key_violations=len(fk_rows),
                wal_pages_log=log_pages,
                wal_pages_checkpointed=ckpt_pages,
            )
        finally:
            conn.close()
