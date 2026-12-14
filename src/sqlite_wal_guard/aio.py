"""Asyncio-friendly wrapper around WalDatabase using a bounded worker pool."""

from __future__ import annotations

import asyncio
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator, Callable, Optional, Sequence, TypeVar

from .core import IntegrityReport, PathLike, WalConfig, WalDatabase
from .metrics import LockMetrics, QueryObserver

T = TypeVar("T")


class AsyncWalDatabase:
    """Non-blocking asyncio adapter for WalDatabase.

    Offloads blocking SQLite disk I/O and lock acquisition onto a dedicated
    ThreadPoolExecutor so asyncio event loops (FastAPI, aiohttp, background
    daemons) remain responsive under write contention.
    """

    def __init__(
        self,
        db_path: PathLike,
        config: Optional[WalConfig] = None,
        *,
        max_workers: int = 4,
        observer: Optional[QueryObserver] = None,
        lock_metrics: Optional[LockMetrics] = None,
    ) -> None:
        if max_workers < 1:
            raise ValueError("max_workers must be >= 1")
        self._sync_db = WalDatabase(
            db_path, config=config, observer=observer, lock_metrics=lock_metrics
        )
        self._max_workers = max_workers
        self._executor = ThreadPoolExecutor(
            max_workers=max_workers,
            thread_name_prefix="sqlite-wal-guard",
        )
        self._closed = False

    @property
    def db_path(self) -> Path:
        return self._sync_db.db_path

    @property
    def config(self) -> WalConfig:
        return self._sync_db.config

    @property
    def observer(self) -> Optional[QueryObserver]:
        return self._sync_db.observer

    @property
    def lock_metrics(self) -> Optional[LockMetrics]:
        return self._sync_db.lock_metrics

    async def _run(self, fn: Callable[..., T], *args, **kwargs) -> T:
        if self._closed:
            raise RuntimeError("AsyncWalDatabase is closed")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(
            self._executor, lambda: fn(*args, **kwargs)
        )

    async def run_read(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Execute a synchronous callable inside a WAL read snapshot on a worker thread."""

        def _work() -> T:
            with self._sync_db.read() as conn:
                return fn(conn)

        return await self._run(_work)

    async def run_write(self, fn: Callable[[sqlite3.Connection], T]) -> T:
        """Execute a synchronous callable inside a retried BEGIN IMMEDIATE transaction
        on a worker thread."""

        def _work() -> T:
            with self._sync_db.write() as conn:
                return fn(conn)

        return await self._run(_work)

    async def fetch_all(
        self, sql: str, parameters: Sequence[object] = ()
    ) -> list[dict[str, object]]:
        """Run a read query and return rows materialized as plain dictionaries."""

        def _query(conn: sqlite3.Connection) -> list[dict[str, object]]:
            rows = conn.execute(sql, parameters).fetchall()
            return [dict(row) for row in rows]

        return await self.run_read(_query)

    async def fetch_one(
        self, sql: str, parameters: Sequence[object] = ()
    ) -> Optional[dict[str, object]]:
        """Run a read query and return the first row as a dictionary, or None."""

        def _query(conn: sqlite3.Connection) -> Optional[dict[str, object]]:
            row = conn.execute(sql, parameters).fetchone()
            return dict(row) if row is not None else None

        return await self.run_read(_query)

    async def execute_write(
        self, sql: str, parameters: Sequence[object] = ()
    ) -> int:
        """Execute a single write statement inside a retried BEGIN IMMEDIATE transaction."""
        return await self._run(self._sync_db.execute_write, sql, parameters)

    async def checkpoint(self, mode: str = "PASSIVE") -> tuple[int, int]:
        """Run PRAGMA wal_checkpoint(mode) without blocking the event loop."""
        return await self._run(self._sync_db.checkpoint, mode)

    async def online_backup(
        self,
        target_path: PathLike,
        *,
        pages_per_step: int = 250,
        sleep_between_steps_s: float = 0.01,
    ) -> Path:
        """Create an atomic online snapshot backup without blocking the event loop."""
        return await self._run(
            self._sync_db.online_backup,
            target_path,
            pages_per_step=pages_per_step,
            sleep_between_steps_s=sleep_between_steps_s,
        )

    async def verify_integrity(self, *, quick: bool = False) -> IntegrityReport:
        """Run page, B-tree, and foreign-key checks without blocking the event loop."""
        return await self._run(self._sync_db.verify_integrity, quick=quick)

    async def close(self) -> None:
        """Shut down the internal worker thread pool."""
        if not self._closed:
            self._closed = True
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(
                None, lambda: self._executor.shutdown(wait=True)
            )

    async def __aenter__(self) -> AsyncWalDatabase:
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()


@asynccontextmanager
async def open_async_wal(
    db_path: PathLike,
    config: Optional[WalConfig] = None,
    *,
    max_workers: int = 4,
) -> AsyncIterator[AsyncWalDatabase]:
    """Convenience async context manager opening and closing an AsyncWalDatabase."""
    db = AsyncWalDatabase(db_path, config=config, max_workers=max_workers)
    try:
        yield db
    finally:
        await db.close()
