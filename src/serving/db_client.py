"""
Serving Layer Database Manager (Proposal Section III.4 & Note 8 Lambda Architecture).
- Connects to PostgreSQL (`postgresql-service`) to store and merge Batch Views & Real-time Speed Views.
- Automatically falls back to a local SQLite database (`data/serving_layer.db`) if PostgreSQL is not running,
  ensuring 100% reproducibility both inside Docker Compose and in standalone local execution.
"""

from __future__ import annotations

import logging
import re
import sqlite3
from pathlib import Path
from typing import Any, List, Optional

import pandas as pd

from src.config import BASE_DIR, DB_CONFIG, DatabaseConfig

logger = logging.getLogger(__name__)

_SAFE_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


def _validate_identifier(name: str, kind: str = "identifier") -> str:
    if not _SAFE_IDENT_RE.match(name):
        raise ValueError(f"Invalid SQL {kind}: {name!r}")
    return name


class ServingDatabaseClient:
    """Unified database client for the Lambda Architecture Serving Layer."""

    def __init__(self, config: DatabaseConfig = DB_CONFIG, force_sqlite: bool = False) -> None:
        self.config = config
        self.force_sqlite = force_sqlite
        self._engine: Any = None
        self._using_postgres: bool = False
        self._schema_initialized: bool = False
        self.last_error: Optional[str] = None
        self._initialize_connection()

    @property
    def is_postgres(self) -> bool:
        return self._using_postgres

    @property
    def backend_name(self) -> str:
        return (
            #  Hỗ trợ song song cả PostgreSQL trong Docker và SQLite dự phòng khi demo
            f"PostgreSQL ({self.config.host}:{self.config.port}/{self.config.database})"
            if self._using_postgres
            else f"SQLite Local ({self.config.sqlite_fallback_path.name})"
        )

    def _initialize_connection(self) -> None:
        if not self.force_sqlite:
            # Code cố kết nối PostgreSQL trước, nếu timeout 3s không thấy thì tự chuyển sang SQLite
            try:
                from sqlalchemy import create_engine, text

                engine = create_engine(
                    self.config.sqlalchemy_postgres_url,
                    connect_args={"connect_timeout": 3},
                    pool_pre_ping=True,
                )
                with engine.connect() as conn:
                    conn.execute(text("SELECT 1"))
                self._engine = engine
                self._using_postgres = True
                logger.info("Connected to PostgreSQL Serving Layer at %s", self.config.host)
                return
            except Exception as exc:
                if self.config.require_postgres:
                    raise RuntimeError(
                        f"PostgreSQL is required (REQUIRE_POSTGRES=true) but unreachable at "
                        f"{self.config.host}:{self.config.port}/{self.config.database}: {exc}"
                    ) from exc
                logger.warning(
                    "PostgreSQL not reachable (%s). Falling back to local SQLite Serving Layer (%s).",
                    exc,
                    self.config.sqlite_fallback_path,
                )

        self._using_postgres = False
        self.config.sqlite_fallback_path.parent.mkdir(parents=True, exist_ok=True)
        self.ensure_schema()

    def ensure_schema(self) -> None:
        """Initialize Serving Layer tables & views if they do not exist."""
        if self._schema_initialized:
            return
        init_sql_path = BASE_DIR / "sql" / "init.sql"
        if not init_sql_path.exists():
            return
        raw_sql = init_sql_path.read_text(encoding="utf-8")

        try:
            if self._using_postgres and self._engine is not None:
                from sqlalchemy import text

                with self._engine.begin() as conn:
                    conn.execute(text(raw_sql))
            else:
                # Adapt PostgreSQL SERIAL & CREATE OR REPLACE VIEW syntax for SQLite compatibility
                sqlite_sql = raw_sql.replace(
                    "SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT"
                )
                sqlite_sql = re.sub(
                    r"CREATE\s+OR\s+REPLACE\s+VIEW\s+([a-zA-Z_][a-zA-Z0-9_]*)\s+AS",
                    r"DROP VIEW IF EXISTS \1;\nCREATE VIEW \1 AS",
                    sqlite_sql,
                    flags=re.IGNORECASE,
                )
                with sqlite3.connect(self.config.sqlite_fallback_path) as conn:
                    conn.executescript(sqlite_sql)
                    conn.commit()
            self._schema_initialized = True
        except Exception:
            self._schema_initialized = False
            raise

    def _table_exists(self, table_name: str) -> bool:
        _validate_identifier(table_name, "table name")
        if self._using_postgres and self._engine is not None:
            from sqlalchemy import text

            with self._engine.connect() as conn:
                row = conn.execute(
                    text(
                        "SELECT 1 FROM information_schema.tables "
                        "WHERE table_schema = 'public' AND table_name = :t"
                    ),
                    {"t": table_name},
                ).fetchone()
                return row is not None
        with sqlite3.connect(self.config.sqlite_fallback_path) as conn:
            row = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",
                (table_name,),
            ).fetchone()
            return row is not None

    def write_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        if_exists: str = "replace",
    ) -> None:
        """
        Write a Pandas DataFrame into the Serving Layer table atomically.
        When `if_exists='replace'` and the target table already exists from `sql/init.sql`,
        performs `DELETE` + `INSERT` inside a single transaction so PRIMARY KEYs, INDEXes,
        column types, and DEFAULT constraints are strictly preserved.
        """
        _validate_identifier(table_name, "table name")
        for col in df.columns:
            _validate_identifier(str(col), "column name")
        self.ensure_schema()

        exists = self._table_exists(table_name)

        if self._using_postgres and self._engine is not None:
            from sqlalchemy import text

            with self._engine.begin() as conn:
                if if_exists == "replace" and exists:
                    conn.execute(text(f"DELETE FROM {table_name}"))
                    if not df.empty:
                        df.to_sql(
                            table_name,
                            conn,
                            if_exists="append",
                            index=False,
                            method="multi",
                            chunksize=500,
                        )
                elif not df.empty or not exists:
                    df.to_sql(
                        table_name,
                        conn,
                        if_exists=if_exists,
                        index=False,
                        method="multi",
                        chunksize=500,
                    )
        else:
            with sqlite3.connect(self.config.sqlite_fallback_path) as conn:
                if if_exists == "replace" and exists:
                    conn.execute(f"DELETE FROM {table_name}")
                    if not df.empty:
                        df.to_sql(table_name, conn, if_exists="append", index=False)
                elif not df.empty or not exists:
                    df.to_sql(table_name, conn, if_exists=if_exists, index=False)
                conn.commit()

    def upsert_dataframe(
        self,
        df: pd.DataFrame,
        table_name: str,
        conflict_columns: List[str],
    ) -> None:
        """
        Idempotently upsert a DataFrame using `INSERT ... ON CONFLICT (...) DO UPDATE`
        (compatible with both PostgreSQL 15+ and SQLite 3.24+).
        Prevents Primary Key violations and duplicate windows during streaming retries.
        """
        _validate_identifier(table_name, "table name")
        if df.empty:
            return
        cols = [_validate_identifier(str(c), "column name") for c in df.columns]
        conflict_cols = [_validate_identifier(str(c), "conflict column") for c in conflict_columns]
        missing = [c for c in conflict_cols if c not in cols]
        if missing:
            raise ValueError(f"Conflict columns missing from DataFrame: {missing}")

        self.ensure_schema()
        deduped = df.drop_duplicates(subset=conflict_cols, keep="last").copy()
        update_cols = [c for c in cols if c not in conflict_cols]

        col_list = ", ".join(cols)
        conflict_list = ", ".join(conflict_cols)
        if update_cols:
            conflict_clause = (
                f"ON CONFLICT ({conflict_list}) DO UPDATE SET "
                + ", ".join(f"{c} = excluded.{c}" for c in update_cols)
            )
        else:
            conflict_clause = f"ON CONFLICT ({conflict_list}) DO NOTHING"

        # Normalize NaN/NaT to None so both psycopg2 and sqlite3 store SQL NULL
        records = [
            {c: (None if pd.isna(v) else (v.item() if hasattr(v, "item") else v)) for c, v in zip(cols, row)}
            for row in deduped[cols].itertuples(index=False, name=None)
        ]

        if self._using_postgres and self._engine is not None:
            from sqlalchemy import text

            placeholders = ", ".join(f":{c}" for c in cols)
            stmt = text(f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders}) {conflict_clause}")
            with self._engine.begin() as conn:
                conn.execute(stmt, records)
        else:
            placeholders = ", ".join("?" for _ in cols)
            sql = f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders}) {conflict_clause}"
            rows = [tuple(rec[c] for c in cols) for rec in records]
            with sqlite3.connect(self.config.sqlite_fallback_path) as conn:
                conn.executemany(sql, rows)
                conn.commit()

    def read_table(self, table_name: str, limit: Optional[int] = None) -> pd.DataFrame:
        """Read a Serving Layer table or view into a Pandas DataFrame."""
        _validate_identifier(table_name, "table name")
        query = f"SELECT * FROM {table_name}"
        if limit is not None:
            query += f" LIMIT {int(limit)}"
        return self.query_df(query)

    def query_df(self, sql_query: str) -> pd.DataFrame:
        """Execute an arbitrary SQL SELECT query against the Serving Layer."""
        try:
            if self._using_postgres and self._engine is not None:
                result = pd.read_sql_query(sql_query, self._engine)
            else:
                with sqlite3.connect(self.config.sqlite_fallback_path) as conn:
                    result = pd.read_sql_query(sql_query, conn)
            self.last_error = None
            return result
        except Exception as exc:
            self.last_error = str(exc)
            logger.warning("Query failed (%s): %s", sql_query, exc)
            return pd.DataFrame()

