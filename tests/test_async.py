"""Real asyncio concurrency and online backup tests for AsyncWalDatabase."""

from __future__ import annotations

import asyncio
import tempfile
import unittest
from pathlib import Path

from sqlite_wal_guard import AsyncWalDatabase, WalConfig, open_async_wal


class TestAsyncWalDatabase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "async_state.sqlite3"
        self.db = AsyncWalDatabase(
            self.db_path,
            WalConfig(busy_timeout_ms=4000, synchronous="NORMAL", foreign_keys=True),
            max_workers=4,
        )
        await self.db.execute_write(
            """
            CREATE TABLE counters (
                name TEXT PRIMARY KEY,
                total INTEGER NOT NULL DEFAULT 0
            );
            """
        )
        await self.db.execute_write(
            "INSERT INTO counters (name, total) VALUES (?, ?);",
            ("events", 0),
        )

    async def asyncTearDown(self) -> None:
        await self.db.close()
        self._tmpdir.cleanup()

    async def test_concurrent_async_writers_and_readers(self) -> None:
        async def bump_many(times: int) -> None:
            for _ in range(times):
                await self.db.execute_write(
                    "UPDATE counters SET total = total + 1 WHERE name = 'events';"
                )

        async def poll_reads(samples: int) -> list[int]:
            seen: list[int] = []
            for _ in range(samples):
                row = await self.db.fetch_one(
                    "SELECT total FROM counters WHERE name = ?;",
                    ("events",),
                )
                self.assertIsNotNone(row)
                seen.append(int(row["total"]))  # type: ignore[index,arg-type]
                await asyncio.sleep(0.002)
            return seen

        results = await asyncio.gather(
            bump_many(15),
            bump_many(15),
            bump_many(15),
            bump_many(15),
            poll_reads(12),
        )
        observed_reads = results[-1]
        self.assertEqual(len(observed_reads), 12)

        final_row = await self.db.fetch_one(
            "SELECT total FROM counters WHERE name = 'events';"
        )
        self.assertIsNotNone(final_row)
        self.assertEqual(final_row["total"], 60)  # type: ignore[index]

    async def test_open_async_wal_backup_and_integrity(self) -> None:
        backup_file = Path(self._tmpdir.name) / "async_backup.sqlite3"
        await self.db.execute_write(
            "UPDATE counters SET total = 42 WHERE name = 'events';"
        )
        out = await self.db.online_backup(backup_file, pages_per_step=100)
        self.assertTrue(out.exists())

        async with open_async_wal(backup_file) as restored:
            report = await restored.verify_integrity()
            self.assertTrue(report.ok)
            rows = await restored.fetch_all("SELECT name, total FROM counters;")
            self.assertEqual(rows, [{"name": "events", "total": 42}])


if __name__ == "__main__":
    unittest.main()
