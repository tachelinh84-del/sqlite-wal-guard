"""Real on-disk tests for QueryObserver, LockMetrics, and the benchmark CLI."""

from __future__ import annotations

import asyncio
import io
import json
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from sqlite_wal_guard import AsyncWalDatabase, LockMetrics, QueryObserver, WalDatabase
from sqlite_wal_guard.cli import main

SLOW_SQL = (
    "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 300000) "
    "SELECT COUNT(*) FROM c;"
)


class TestQueryObserver(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "metrics.sqlite3"

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def test_records_user_statements_and_skips_control_statements(self) -> None:
        observer = QueryObserver(slow_threshold_s=60.0)
        db = WalDatabase(self.db_path, observer=observer)
        with db.write() as conn:
            conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT);")
            conn.executemany("INSERT INTO t (v) VALUES (?);", [("a",), ("b",), ("c",)])
        with db.read() as conn:
            self.assertEqual(conn.execute("SELECT COUNT(*) FROM t;").fetchone()[0], 3)

        snap = observer.snapshot()
        self.assertEqual(snap["queries"], 3)
        self.assertEqual(snap["slow_queries"], 0)
        self.assertGreaterEqual(snap["max_time_s"], snap["avg_time_s"])

    def test_include_control_statements_counts_pragmas_and_transactions(self) -> None:
        observer = QueryObserver(slow_threshold_s=60.0, include_control_statements=True)
        db = WalDatabase(self.db_path, observer=observer)
        with db.read() as conn:
            conn.execute("SELECT 1;")
        self.assertGreater(observer.snapshot()["queries"], 1)

    def test_slow_query_is_logged_and_reset_clears(self) -> None:
        observer = QueryObserver(slow_threshold_s=0.001)
        db = WalDatabase(self.db_path, observer=observer)
        with db.read() as conn:
            self.assertEqual(conn.execute(SLOW_SQL).fetchone()[0], 300000)

        slow = observer.slow_queries
        self.assertEqual(len(slow), 1)
        self.assertIn("WITH RECURSIVE", slow[0].sql)
        self.assertGreaterEqual(slow[0].duration_s, 0.001)

        observer.reset()
        self.assertEqual(observer.snapshot()["queries"], 0)
        self.assertEqual(observer.slow_queries, [])

    def test_max_slow_entries_keeps_most_recent(self) -> None:
        observer = QueryObserver(slow_threshold_s=0.0, max_slow_entries=2)
        db = WalDatabase(self.db_path, observer=observer)
        with db.read() as conn:
            for i in range(5):
                conn.execute(f"SELECT {i};")
        self.assertEqual([q.sql for q in observer.slow_queries], ["SELECT 3;", "SELECT 4;"])
        self.assertEqual(observer.snapshot()["queries"], 5)

    def test_invalid_arguments(self) -> None:
        with self.assertRaises(ValueError):
            QueryObserver(slow_threshold_s=-1)
        with self.assertRaises(ValueError):
            QueryObserver(max_slow_entries=0)
        with self.assertRaises(ValueError):
            LockMetrics(contention_threshold_s=-0.1)


class TestLockMetrics(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "locks.sqlite3"

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def test_counts_every_write_and_detects_contention(self) -> None:
        metrics = LockMetrics(contention_threshold_s=0.001)
        db = WalDatabase(self.db_path, lock_metrics=metrics)
        with db.write() as conn:
            conn.execute("CREATE TABLE c (n INTEGER NOT NULL);")
            conn.execute("INSERT INTO c VALUES (0);")
        metrics.reset()

        holding = threading.Event()
        release = threading.Event()

        def hold_lock() -> None:
            with db.write() as conn:
                conn.execute("UPDATE c SET n = n + 1;")
                holding.set()
                release.wait(timeout=5)

        holder = threading.Thread(target=hold_lock)
        holder.start()
        holding.wait(timeout=5)
        threading.Timer(0.05, release.set).start()
        with db.write() as conn:
            conn.execute("UPDATE c SET n = n + 1;")
        holder.join()

        snap = metrics.snapshot()
        self.assertEqual(snap["acquisitions"], 2)
        self.assertGreaterEqual(snap["contended"], 1)
        self.assertGreaterEqual(snap["max_wait_s"], 0.03)
        with db.read() as conn:
            self.assertEqual(conn.execute("SELECT n FROM c;").fetchone()[0], 2)

    def test_async_adapter_passes_metrics_through(self) -> None:
        async def scenario() -> tuple[dict[str, object], int]:
            metrics = LockMetrics()
            async with AsyncWalDatabase(self.db_path, lock_metrics=metrics) as adb:
                self.assertIs(adb.lock_metrics, metrics)
                await adb.execute_write("CREATE TABLE a (v INTEGER);")
                await asyncio.gather(*(adb.execute_write("INSERT INTO a VALUES (1);") for _ in range(10)))
                row = await adb.fetch_one("SELECT COUNT(*) AS n FROM a;")
            return metrics.snapshot(), int(row["n"])  # type: ignore[index]

        snap, rows = asyncio.run(scenario())
        self.assertEqual(rows, 10)
        # One acquisition per write transaction; a transaction retried after a
        # transient lock error is counted again, so allow >= rather than ==.
        self.assertGreaterEqual(snap["acquisitions"], 11)


class TestBenchmarkCli(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "bench" / "bench.sqlite3"

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def _run(self, args: list[str]) -> tuple[int, dict[str, object]]:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = main([*args, "--json"])
        return code, json.loads(buf.getvalue())

    def test_benchmark_writes_all_rows_and_cleans_up(self) -> None:
        code, data = self._run(["benchmark", str(self.db_path), "--writers", "3", "--ops", "30"])
        self.assertEqual(code, 0)
        self.assertTrue(data["ok"])
        self.assertEqual(data["total_ops"], 90)
        self.assertEqual(data["rows_written"], 90)
        self.assertEqual(data["lock"]["acquisitions"], 90)  # type: ignore[index]
        self.assertGreater(data["ops_per_s"], 0)

        db = WalDatabase(self.db_path)
        with db.read() as conn:
            leftovers = conn.execute(
                "SELECT name FROM sqlite_master WHERE name LIKE '_swg_benchmark_%';"
            ).fetchall()
        self.assertEqual(leftovers, [])

    def test_benchmark_rejects_invalid_arguments(self) -> None:
        code, data = self._run(["benchmark", str(self.db_path), "--writers", "0"])
        self.assertEqual(code, 2)
        self.assertFalse(data["ok"])


if __name__ == "__main__":
    unittest.main()
