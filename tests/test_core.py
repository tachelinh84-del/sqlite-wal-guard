"""Real concurrency, online backup, and integrity tests against live SQLite WAL files."""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from sqlite_wal_guard import WalConfig, WalDatabase, retry_on_locked


class TestSqliteWalGuard(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "app_state.sqlite3"
        self.db = WalDatabase(
            self.db_path,
            WalConfig(busy_timeout_ms=4000, synchronous="NORMAL", foreign_keys=True),
        )
        with self.db.write() as conn:
            conn.execute(
                """
                CREATE TABLE accounts (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    name TEXT NOT NULL UNIQUE,
                    balance INTEGER NOT NULL DEFAULT 0
                );
                """
            )
            conn.execute(
                """
                CREATE TABLE ledger (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    account_id INTEGER NOT NULL,
                    delta INTEGER NOT NULL,
                    FOREIGN KEY (account_id) REFERENCES accounts(id) ON DELETE CASCADE
                );
                """
            )
            conn.execute(
                "INSERT INTO accounts (name, balance) VALUES (?, ?);",
                ("primary", 0),
            )

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def test_wal_pragmas_applied(self) -> None:
        conn = self.db.connect()
        try:
            journal_mode = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            fk_enabled = conn.execute("PRAGMA foreign_keys;").fetchone()[0]
            self.assertEqual(str(journal_mode).lower(), "wal")
            self.assertEqual(int(fk_enabled), 1)
        finally:
            conn.close()

    def test_concurrent_writers_and_readers_zero_busy_failures(self) -> None:
        workers = 8
        increments_per_worker = 25

        @retry_on_locked(max_attempts=10, base_delay_s=0.01, max_delay_s=0.25)
        def deposit_once(amount: int) -> None:
            with self.db.write() as conn:
                conn.execute(
                    "UPDATE accounts SET balance = balance + ? WHERE name = 'primary';",
                    (amount,),
                )
                conn.execute(
                    "INSERT INTO ledger (account_id, delta) VALUES (1, ?);",
                    (amount,),
                )

        def writer_task() -> int:
            for _ in range(increments_per_worker):
                deposit_once(10)
            return increments_per_worker

        def reader_task() -> list[int]:
            observed: list[int] = []
            for _ in range(20):
                with self.db.read() as conn:
                    row = conn.execute(
                        "SELECT balance FROM accounts WHERE id = 1;"
                    ).fetchone()
                    observed.append(int(row["balance"]))
            return observed

        with ThreadPoolExecutor(max_workers=workers + 4) as pool:
            writer_futures = [pool.submit(writer_task) for _ in range(workers)]
            reader_futures = [pool.submit(reader_task) for _ in range(4)]

            for wf in as_completed(writer_futures):
                self.assertEqual(wf.result(), increments_per_worker)
            for rf in as_completed(reader_futures):
                balances = rf.result()
                self.assertEqual(len(balances), 20)
                self.assertTrue(all(b >= 0 and b % 10 == 0 for b in balances))

        with self.db.read() as conn:
            final_balance = conn.execute(
                "SELECT balance FROM accounts WHERE id = 1;"
            ).fetchone()["balance"]
            ledger_count = conn.execute(
                "SELECT COUNT(*) AS cnt FROM ledger;"
            ).fetchone()["cnt"]

        expected_ops = workers * increments_per_worker
        self.assertEqual(final_balance, expected_ops * 10)
        self.assertEqual(ledger_count, expected_ops)

    def test_rollback_on_exception_preserves_consistency(self) -> None:
        with self.assertRaises(sqlite3.IntegrityError):
            with self.db.write() as conn:
                conn.execute(
                    "UPDATE accounts SET balance = 999 WHERE id = 1;"
                )
                # Foreign key violation: account_id 9999 does not exist
                conn.execute(
                    "INSERT INTO ledger (account_id, delta) VALUES (9999, 999);"
                )

        with self.db.read() as conn:
            balance = conn.execute(
                "SELECT balance FROM accounts WHERE id = 1;"
            ).fetchone()["balance"]
        self.assertEqual(balance, 0)

    def test_online_backup_and_integrity_verification(self) -> None:
        for idx in range(30):
            self.db.execute_write(
                "INSERT INTO ledger (account_id, delta) VALUES (1, ?);",
                (idx + 1,),
            )

        backup_path = Path(self._tmpdir.name) / "backups" / "snapshot.sqlite3"
        out = self.db.online_backup(backup_path, pages_per_step=50)
        self.assertTrue(out.exists())

        source_report = self.db.verify_integrity()
        self.assertTrue(source_report.ok)
        self.assertEqual(source_report.foreign_key_violations, 0)

        backup_db = WalDatabase(backup_path)
        backup_report = backup_db.verify_integrity()
        self.assertTrue(backup_report.ok)

        with backup_db.read() as conn:
            count = conn.execute("SELECT COUNT(*) FROM ledger;").fetchone()[0]
        self.assertEqual(count, 30)

        self.db.checkpoint("TRUNCATE")


if __name__ == "__main__":
    unittest.main()
