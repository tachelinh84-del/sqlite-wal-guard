"""Real on-disk tests for SchemaMigrator ordering, idempotency, rollback, and concurrency."""

from __future__ import annotations

import io
import json
import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path

from sqlite_wal_guard import Migration, MigrationError, SchemaMigrator, WalDatabase
from sqlite_wal_guard.cli import main
from sqlite_wal_guard.migrations import split_sql_statements

BASE_MIGRATIONS = [
    Migration(1, "create_users", "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE);"),
    Migration(
        2,
        "create_audit_and_trigger",
        """
        CREATE TABLE audit (id INTEGER PRIMARY KEY, note TEXT NOT NULL);
        CREATE TRIGGER users_audit AFTER INSERT ON users
        BEGIN
            INSERT INTO audit (note) VALUES ('new user; id=' || NEW.id);
        END;
        """,
    ),
    Migration(3, "add_display_name", "ALTER TABLE users ADD COLUMN display_name TEXT;"),
]


class TestSchemaMigrator(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self._tmpdir.name)
        self.db = WalDatabase(self.root / "migrate.sqlite3")

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def _columns(self, table: str) -> list[str]:
        with self.db.read() as conn:
            return [r["name"] for r in conn.execute(f"PRAGMA table_info({table});").fetchall()]

    def test_split_preserves_trigger_body_and_string_semicolons(self) -> None:
        stmts = split_sql_statements(BASE_MIGRATIONS[1].sql)
        self.assertEqual(len(stmts), 2)
        self.assertIn("'new user; id='", stmts[1])
        self.assertTrue(stmts[1].rstrip().endswith("END;"))

    def test_applies_in_order_and_is_idempotent(self) -> None:
        migrator = SchemaMigrator(self.db, reversed(BASE_MIGRATIONS))
        applied = migrator.migrate()
        self.assertEqual([m.version for m in applied], [1, 2, 3])
        self.assertEqual(migrator.current_version(), 3)
        self.assertIn("display_name", self._columns("users"))

        self.assertEqual(migrator.migrate(), [])

        self.db.execute_write("INSERT INTO users (email) VALUES (?);", ("a@example.com",))
        with self.db.read() as conn:
            note = conn.execute("SELECT note FROM audit;").fetchone()["note"]
        self.assertEqual(note, "new user; id=1")

    def test_target_version_applies_partial_set(self) -> None:
        migrator = SchemaMigrator(self.db, BASE_MIGRATIONS)
        applied = migrator.migrate(target=2)
        self.assertEqual([m.version for m in applied], [1, 2])
        self.assertEqual([m.version for m in migrator.pending()], [3])
        self.assertNotIn("display_name", self._columns("users"))

    def test_edited_applied_migration_is_rejected(self) -> None:
        SchemaMigrator(self.db, BASE_MIGRATIONS[:1]).migrate()
        tampered = [Migration(1, "create_users", "CREATE TABLE users (id INTEGER PRIMARY KEY);")]
        with self.assertRaises(MigrationError):
            SchemaMigrator(self.db, tampered).migrate()

    def test_failed_migration_rolls_back_completely(self) -> None:
        broken = BASE_MIGRATIONS[:1] + [
            Migration(2, "half_broken", "CREATE TABLE temp_data (id INTEGER); INSERT INTO missing_table VALUES (1);")
        ]
        migrator = SchemaMigrator(self.db, broken)
        with self.assertRaises(MigrationError):
            migrator.migrate()
        self.assertEqual(migrator.current_version(), 1)
        with self.db.read() as conn:
            exists = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='temp_data';"
            ).fetchone()
        self.assertIsNone(exists)

    def test_concurrent_migrators_apply_each_version_once(self) -> None:
        def run() -> list[int]:
            return [m.version for m in SchemaMigrator(self.db, BASE_MIGRATIONS).migrate()]

        with ThreadPoolExecutor(max_workers=6) as pool:
            results = list(pool.map(lambda _: run(), range(6)))

        applied_counts = sorted(v for r in results for v in r)
        self.assertEqual(applied_counts, [1, 2, 3])
        with self.db.read() as conn:
            rows = conn.execute("SELECT version FROM _schema_migrations ORDER BY version;").fetchall()
        self.assertEqual([r["version"] for r in rows], [1, 2, 3])

    def test_invalid_definitions_are_rejected(self) -> None:
        with self.assertRaises(MigrationError):
            SchemaMigrator(self.db, [Migration(1, "a", "SELECT 1;"), Migration(1, "b", "SELECT 2;")])
        with self.assertRaises(MigrationError):
            SchemaMigrator(self.db, [Migration(0, "zero", "SELECT 1;")])
        with self.assertRaises(MigrationError):
            SchemaMigrator(self.db, [Migration(1, "empty", "   ")])


class TestMigrateCli(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.root = Path(self._tmpdir.name)
        self.mig_dir = self.root / "migrations"
        self.mig_dir.mkdir()
        for m in BASE_MIGRATIONS:
            (self.mig_dir / f"{m.version:04d}_{m.name}.sql").write_text(m.sql, encoding="utf-8")
        self.db_path = self.root / "fresh" / "cli_migrate.sqlite3"

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def _run(self, args: list[str]) -> tuple[int, dict[str, object]]:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = main([*args, "--json"])
        return code, json.loads(buf.getvalue())

    def test_dry_run_then_apply_on_new_database(self) -> None:
        code, data = self._run(["migrate", str(self.db_path), str(self.mig_dir), "--dry-run"])
        self.assertEqual(code, 0)
        self.assertEqual(data["current_version"], 0)
        self.assertEqual(len(data["pending"]), 3)  # type: ignore[arg-type]

        code, data = self._run(["migrate", str(self.db_path), str(self.mig_dir)])
        self.assertEqual(code, 0)
        self.assertEqual(data["applied"], ["0001_create_users", "0002_create_audit_and_trigger", "0003_add_display_name"])
        self.assertEqual(data["current_version"], 3)

        code, data = self._run(["migrate", str(self.db_path), str(self.mig_dir)])
        self.assertEqual(data["applied"], [])

    def test_bad_filename_returns_error_code(self) -> None:
        (self.mig_dir / "oops.sql").write_text("SELECT 1;", encoding="utf-8")
        code, data = self._run(["migrate", str(self.db_path), str(self.mig_dir)])
        self.assertEqual(code, 1)
        self.assertFalse(data["ok"])


if __name__ == "__main__":
    unittest.main()
