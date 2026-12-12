"""Real end-to-end CLI tests for `sqlite-wal-guard` diagnostics subcommands."""

from __future__ import annotations

import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from sqlite_wal_guard import WalDatabase
from sqlite_wal_guard.cli import main


class TestCliCommands(unittest.TestCase):
    def setUp(self) -> None:
        self._tmpdir = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmpdir.name) / "cli_target.sqlite3"
        db = WalDatabase(self.db_path)
        with db.write() as conn:
            conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT NOT NULL);")
            for idx in range(10):
                conn.execute("INSERT INTO items (label) VALUES (?);", (f"item-{idx}",))

    def tearDown(self) -> None:
        self._tmpdir.cleanup()

    def _run_cli_json(self, args: list[str]) -> tuple[int, dict[str, object]]:
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = main([*args, "--json"])
        payload = json.loads(buf.getvalue())
        return code, payload

    def test_stats_json_output(self) -> None:
        code, data = self._run_cli_json(["stats", str(self.db_path)])
        self.assertEqual(code, 0)
        self.assertEqual(str(data["journal_mode"]).lower(), "wal")
        self.assertGreater(int(data["db_size_bytes"]), 0)  # type: ignore[arg-type]

    def test_verify_and_checkpoint_json(self) -> None:
        code, verify_data = self._run_cli_json(["verify", str(self.db_path)])
        self.assertEqual(code, 0)
        self.assertTrue(verify_data["ok"])
        self.assertEqual(verify_data["foreign_key_violations"], 0)

        code_ckpt, ckpt_data = self._run_cli_json(
            ["checkpoint", str(self.db_path), "--mode", "TRUNCATE"]
        )
        self.assertEqual(code_ckpt, 0)
        self.assertEqual(ckpt_data["mode"], "TRUNCATE")

    def test_backup_and_missing_file_exit_code(self) -> None:
        backup_dest = Path(self._tmpdir.name) / "cli_backup.sqlite3"
        code, backup_data = self._run_cli_json(
            ["backup", str(self.db_path), str(backup_dest)]
        )
        self.assertEqual(code, 0)
        self.assertTrue(backup_data["integrity_ok"])
        self.assertTrue(backup_dest.exists())

        missing = Path(self._tmpdir.name) / "does_not_exist.sqlite3"
        code_missing, err_data = self._run_cli_json(["verify", str(missing)])
        self.assertEqual(code_missing, 2)
        self.assertFalse(err_data["ok"])


if __name__ == "__main__":
    unittest.main()
