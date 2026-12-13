"""Ordered, checksummed, transactional schema migrations for SQLite WAL databases."""

from __future__ import annotations

import hashlib
import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Iterable, Optional, Sequence

from .core import PathLike, WalDatabase

MIGRATIONS_TABLE = "_schema_migrations"
_FILENAME_RE = re.compile(r"^(?P<version>\d+)_(?P<name>[A-Za-z0-9_\-]+)\.sql$")


class MigrationError(RuntimeError):
    """Raised when migrations are invalid, tampered with, or fail to apply."""


def split_sql_statements(sql: str) -> list[str]:
    """Split a SQL script into complete statements.

    Uses ``sqlite3.complete_statement`` so semicolons inside string literals,
    comments, and ``CREATE TRIGGER ... BEGIN ... END;`` bodies are preserved.
    """
    statements: list[str] = []
    buffer = ""
    for chunk in sql.split(";"):
        buffer += chunk + ";"
        if sqlite3.complete_statement(buffer):
            stmt = buffer.strip()
            if stmt.rstrip(";").strip():
                statements.append(stmt)
            buffer = ""
    if buffer.rstrip(";").strip():
        raise MigrationError(f"Incomplete SQL statement at end of script: {buffer.strip()[:80]!r}")
    return statements


@dataclass(frozen=True)
class Migration:
    """A single forward-only schema migration."""

    version: int
    name: str
    sql: str

    @property
    def checksum(self) -> str:
        return hashlib.sha256(self.sql.strip().encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class AppliedMigration:
    """A migration already recorded in the migrations table."""

    version: int
    name: str
    checksum: str
    applied_at: str


class SchemaMigrator:
    """Applies migrations in version order, one BEGIN IMMEDIATE transaction per migration.

    Concurrent migrators (threads or processes) are safe: each migration re-checks the
    migrations table while holding the write lock, so it is applied exactly once.
    """

    def __init__(self, db: WalDatabase, migrations: Iterable[Migration]) -> None:
        self.db = db
        ordered = sorted(migrations, key=lambda m: m.version)
        seen: set[int] = set()
        for m in ordered:
            if m.version <= 0:
                raise MigrationError(f"Migration version must be positive: {m.version}")
            if m.version in seen:
                raise MigrationError(f"Duplicate migration version: {m.version}")
            if not split_sql_statements(m.sql):
                raise MigrationError(f"Migration {m.version} ({m.name}) contains no SQL statements")
            seen.add(m.version)
        self.migrations: tuple[Migration, ...] = tuple(ordered)

    @classmethod
    def from_directory(cls, db: WalDatabase, directory: PathLike) -> "SchemaMigrator":
        """Load migrations from files named like ``0001_create_users.sql``."""
        folder = Path(directory)
        if not folder.is_dir():
            raise MigrationError(f"Migrations directory not found: {folder}")
        migrations: list[Migration] = []
        for path in sorted(folder.iterdir()):
            if path.suffix.lower() != ".sql":
                continue
            match = _FILENAME_RE.match(path.name)
            if not match:
                raise MigrationError(
                    f"Invalid migration filename {path.name!r}; expected NNNN_name.sql"
                )
            migrations.append(
                Migration(
                    version=int(match.group("version")),
                    name=match.group("name"),
                    sql=path.read_text(encoding="utf-8"),
                )
            )
        return cls(db, migrations)

    def _ensure_table(self, conn: sqlite3.Connection) -> None:
        conn.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {MIGRATIONS_TABLE} (
                version INTEGER PRIMARY KEY,
                name TEXT NOT NULL,
                checksum TEXT NOT NULL,
                applied_at TEXT NOT NULL
            );
            """
        )

    def applied(self) -> list[AppliedMigration]:
        """Return migrations already recorded in the database, ordered by version."""
        with self.db.write() as conn:
            self._ensure_table(conn)
            rows = conn.execute(
                f"SELECT version, name, checksum, applied_at FROM {MIGRATIONS_TABLE} ORDER BY version;"
            ).fetchall()
        return [
            AppliedMigration(int(r["version"]), str(r["name"]), str(r["checksum"]), str(r["applied_at"]))
            for r in rows
        ]

    def current_version(self) -> int:
        applied = self.applied()
        return applied[-1].version if applied else 0

    def _verify_checksums(self, applied: Sequence[AppliedMigration]) -> None:
        known = {m.version: m for m in self.migrations}
        for row in applied:
            m = known.get(row.version)
            if m is not None and m.checksum != row.checksum:
                raise MigrationError(
                    f"Checksum mismatch for applied migration {row.version} ({row.name}); "
                    "applied migrations must not be edited"
                )

    def pending(self, target: Optional[int] = None) -> list[Migration]:
        """Return migrations not yet applied, up to and including ``target`` if given."""
        applied = self.applied()
        self._verify_checksums(applied)
        done = {row.version for row in applied}
        return [
            m
            for m in self.migrations
            if m.version not in done and (target is None or m.version <= target)
        ]

    def migrate(self, target: Optional[int] = None) -> list[Migration]:
        """Apply pending migrations in order and return the ones applied by this call."""
        if target is not None and target < 0:
            raise MigrationError("target must be >= 0")
        applied_now: list[Migration] = []
        for m in self.pending(target):
            statements = split_sql_statements(m.sql)
            try:
                with self.db.write() as conn:
                    self._ensure_table(conn)
                    exists = conn.execute(
                        f"SELECT 1 FROM {MIGRATIONS_TABLE} WHERE version = ?;", (m.version,)
                    ).fetchone()
                    if exists:
                        continue
                    for stmt in statements:
                        conn.execute(stmt)
                    conn.execute(
                        f"INSERT INTO {MIGRATIONS_TABLE} (version, name, checksum, applied_at) "
                        "VALUES (?, ?, ?, ?);",
                        (
                            m.version,
                            m.name,
                            m.checksum,
                            datetime.now(timezone.utc).isoformat(timespec="seconds"),
                        ),
                    )
            except sqlite3.Error as exc:
                raise MigrationError(
                    f"Migration {m.version} ({m.name}) failed and was rolled back: {exc}"
                ) from exc
            applied_now.append(m)
        return applied_now
