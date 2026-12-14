"""Thread-safe query timing and write-lock contention metrics for WalDatabase."""

from __future__ import annotations

import sqlite3
import threading
import time
from collections import deque
from dataclasses import dataclass
from typing import Deque, Optional

_CONTROL_PREFIXES = ("PRAGMA", "BEGIN", "COMMIT", "ROLLBACK", "SAVEPOINT", "RELEASE", "END")


def _is_control_statement(sql: str) -> bool:
    head = sql.lstrip().split(None, 1)
    return bool(head) and head[0].upper().rstrip(";") in _CONTROL_PREFIXES


@dataclass(frozen=True)
class SlowQuery:
    """A statement whose execution time reached the observer's slow threshold."""

    sql: str
    duration_s: float
    recorded_at: float


class QueryObserver:
    """Records statement execution times and keeps a log of slow statements.

    Timing covers ``Connection.execute`` / ``executemany`` (for SELECT this is the
    time to plan the query and produce the first row). Internal control statements
    (PRAGMA, BEGIN, COMMIT, ...) are skipped unless ``include_control_statements``.

    ``max_slow_entries`` is ``None`` (unbounded) by default; set it to keep only the
    most recent N slow statements in long-running processes.
    """

    def __init__(
        self,
        slow_threshold_s: float = 0.1,
        *,
        max_slow_entries: Optional[int] = None,
        include_control_statements: bool = False,
    ) -> None:
        if slow_threshold_s < 0:
            raise ValueError("slow_threshold_s must be >= 0")
        if max_slow_entries is not None and max_slow_entries < 1:
            raise ValueError("max_slow_entries must be >= 1 or None")
        self.slow_threshold_s = slow_threshold_s
        self.include_control_statements = include_control_statements
        self._lock = threading.Lock()
        self._slow: Deque[SlowQuery] = deque(maxlen=max_slow_entries)
        self._count = 0
        self._total_s = 0.0
        self._max_s = 0.0

    def record(self, sql: str, duration_s: float) -> None:
        if not self.include_control_statements and _is_control_statement(sql):
            return
        with self._lock:
            self._count += 1
            self._total_s += duration_s
            if duration_s > self._max_s:
                self._max_s = duration_s
            if duration_s >= self.slow_threshold_s:
                self._slow.append(SlowQuery(" ".join(sql.split()), duration_s, time.time()))

    @property
    def slow_queries(self) -> list[SlowQuery]:
        with self._lock:
            return list(self._slow)

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            return {
                "queries": self._count,
                "total_time_s": round(self._total_s, 6),
                "avg_time_s": round(self._total_s / self._count, 6) if self._count else 0.0,
                "max_time_s": round(self._max_s, 6),
                "slow_threshold_s": self.slow_threshold_s,
                "slow_queries": len(self._slow),
            }

    def reset(self) -> None:
        with self._lock:
            self._slow.clear()
            self._count = 0
            self._total_s = 0.0
            self._max_s = 0.0


class LockMetrics:
    """Counts BEGIN IMMEDIATE write-lock acquisitions and how long each one waited.

    An acquisition is counted as contended when its wait reached
    ``contention_threshold_s`` (default 1 ms), which in practice means another
    connection was holding the write lock.
    """

    def __init__(self, contention_threshold_s: float = 0.001) -> None:
        if contention_threshold_s < 0:
            raise ValueError("contention_threshold_s must be >= 0")
        self.contention_threshold_s = contention_threshold_s
        self._lock = threading.Lock()
        self._acquisitions = 0
        self._contended = 0
        self._total_wait_s = 0.0
        self._max_wait_s = 0.0

    def record(self, wait_s: float) -> None:
        with self._lock:
            self._acquisitions += 1
            self._total_wait_s += wait_s
            if wait_s > self._max_wait_s:
                self._max_wait_s = wait_s
            if wait_s >= self.contention_threshold_s:
                self._contended += 1

    def snapshot(self) -> dict[str, object]:
        with self._lock:
            n = self._acquisitions
            return {
                "acquisitions": n,
                "contended": self._contended,
                "contention_ratio": round(self._contended / n, 4) if n else 0.0,
                "total_wait_s": round(self._total_wait_s, 6),
                "avg_wait_s": round(self._total_wait_s / n, 6) if n else 0.0,
                "max_wait_s": round(self._max_wait_s, 6),
            }

    def reset(self) -> None:
        with self._lock:
            self._acquisitions = 0
            self._contended = 0
            self._total_wait_s = 0.0
            self._max_wait_s = 0.0


class ObservedConnection(sqlite3.Connection):
    """sqlite3.Connection subclass that reports statement timings to a QueryObserver."""

    swg_observer: Optional[QueryObserver] = None

    def execute(self, sql, parameters=(), /):  # type: ignore[override]
        start = time.perf_counter()
        try:
            return super().execute(sql, parameters)
        finally:
            if self.swg_observer is not None:
                self.swg_observer.record(sql, time.perf_counter() - start)

    def executemany(self, sql, seq_of_parameters, /):  # type: ignore[override]
        start = time.perf_counter()
        try:
            return super().executemany(sql, seq_of_parameters)
        finally:
            if self.swg_observer is not None:
                self.swg_observer.record(sql, time.perf_counter() - start)
