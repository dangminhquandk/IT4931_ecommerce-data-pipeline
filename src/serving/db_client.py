"""
Serving Layer Database Manager (Proposal Section III.4 & Note 8 Lambda Architecture).
- Connects to PostgreSQL (`postgresql-service`) to store and merge Batch Views & Real-time Speed Views.
- Automatically falls back to a local SQLite database (`data/serving_layer.db`) if PostgreSQL is not running,
  ensuring 100% reproducibility both inside Docker Compose and in standalone local execution.
"""

from __future__ import annotations

import contextlib
import logging
import re
import sqlite3
from datetime import datetime
from pathlib import Path
from typing import Any, Iterator, List, Optional

import numpy as np
import pandas as pd

from src.config import BASE_DIR, DB_CONFIG, DatabaseConfig

logger = logging.getLogger(__name__)

_SAFE_IDENT_RE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")
_EXPECTED_TABLES = frozenset(
    {
        "batch_revenue_summary",
        "batch_top_products",
        "batch_order_status_summary",
        "batch_customer_segments",
        "data_quality_report",
        "streaming_window_metrics",
        "streaming_category_metrics",
        "benchmark_results",
        "storage_comparison",
        "rowgroup_experiments",
        "quarantine_records",
    }
)
_EXPECTED_VIEWS = frozenset({"v_lambda_unified_sales"})


def _normalize_sql_value(value: Any, using_postgres: bool) -> Any:
    """Normalize Pandas/NumPy scalars and timestamps for psycopg2 and sqlite3 bindings."""
    if value is None:
        return None
    try:
        if pd.isna(value):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(value, pd.Timestamp):
        ts = value.tz_localize(None) if value.tzinfo is not None else value
        return ts.to_pydatetime() if using_postgres else ts.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, np.datetime64):
        ts = pd.Timestamp(value)
        return ts.to_pydatetime() if using_postgres else ts.strftime("%Y-%m-%d %H:%M:%S")
    if isinstance(value, datetime):
        dt = value.replace(tzinfo=None) if value.tzinfo is not None else value
        return dt if using_postgres else dt.strftime("%Y-%m-%d %H:%M:%S")
    if hasattr(value, "item"):
        return value.item()
    return value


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
                self.ensure_schema()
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

    @contextlib.contextmanager
    def _sqlite_connect(self, write: bool = False) -> Iterator[sqlite3.Connection]:
        """Open SQLite connection with busy_timeout; enable WAL only on write paths to avoid dirtying read-only opens."""
        conn = sqlite3.connect(self.config.sqlite_fallback_path, timeout=5.0)
        try:
            conn.execute("PRAGMA busy_timeout=5000;")
            if write:
                conn.execute("PRAGMA journal_mode=WAL;")
            yield conn
        finally:
            conn.close()

    def _schema_complete(self) -> bool:
        """Check whether all expected Serving Layer tables and views already exist."""
        if self._using_postgres and self._engine is not None:
            from sqlalchemy import text

            with self._engine.connect() as conn:
                tables = {
                    row[0]
                    for row in conn.execute(
                        text(
                            "SELECT table_name FROM information_schema.tables "
                            "WHERE table_schema = 'public'"
                        )
                    ).fetchall()
                }
                views = {
                    row[0]
                    for row in conn.execute(
                        text(
                            "SELECT table_name FROM information_schema.views "
                            "WHERE table_schema = 'public'"
                        )
                    ).fetchall()
                }
            return _EXPECTED_TABLES.issubset(tables) and _EXPECTED_VIEWS.issubset(views)

        if not self.config.sqlite_fallback_path.exists():
            return False
        with self._sqlite_connect(write=False) as conn:
            rows = conn.execute(
                "SELECT type, name FROM sqlite_master WHERE type IN ('table', 'view')"
            ).fetchall()
        tables = {name for typ, name in rows if typ == "table"}
        views = {name for typ, name in rows if typ == "view"}
        return _EXPECTED_TABLES.issubset(tables) and _EXPECTED_VIEWS.issubset(views)

    def ensure_schema(self) -> None:
        """Initialize Serving Layer tables & views if they do not exist."""
        if self._schema_initialized:
            return
        if self._schema_complete():
            self._schema_initialized = True
            return
        init_sql_path = BASE_DIR / "sql" / "init.sql"
        if not init_sql_path.exists():
            return
        raw_sql = init_sql_path.read_text(encoding="utf-8")

        try:
            if self._using_postgres and self._engine is not None:
                from sqlalchemy import text

                with self._engine.begin() as conn:
                    conn.execute(text("SELECT pg_advisory_xact_lock(4931001)"))
                    existing = {
                        row[0]
                        for row in conn.execute(
                            text(
                                "SELECT table_name FROM information_schema.tables "
                                "WHERE table_schema = 'public'"
                            )
                        ).fetchall()
                    }
                    existing_views = {
                        row[0]
                        for row in conn.execute(
                            text(
                                "SELECT table_name FROM information_schema.views "
                                "WHERE table_schema = 'public'"
                            )
                        ).fetchall()
                    }
                    if not (_EXPECTED_TABLES.issubset(existing) and _EXPECTED_VIEWS.issubset(existing_views)):
                        conn.execute(text(raw_sql))
            else:
                # Adapt PostgreSQL SERIAL & CREATE OR REPLACE VIEW syntax for SQLite compatibility
                sqlite_sql = raw_sql.replace(
                    "SERIAL PRIMARY KEY", "INTEGER PRIMARY KEY AUTOINCREMENT"
                )
                sqlite_sql = re.sub(
                    r"CREATE\s+OR\s+REPLACE\s+VIEW\s+([a-zA-Z_][a-zA-Z0-9_]*)\s+AS",
                    r"CREATE VIEW IF NOT EXISTS \1 AS",
                    sqlite_sql,
                    flags=re.IGNORECASE,
                )
                with self._sqlite_connect(write=True) as conn:
                    conn.executescript(sqlite_sql)
                    conn.commit()
            self._schema_initialized = True
        except Exception:
            self._schema_initialized = False
            raise

    def close(self) -> None:
        """Release underlying SQLAlchemy connection pool resources."""
        if self._engine is not None:
            self._engine.dispose()
            self._engine = None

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
        with self._sqlite_connect(write=False) as conn:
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
            with self._sqlite_connect(write=True) as conn:
                if if_exists == "replace" and exists:
                    conn.execute(f"DELETE FROM {table_name}")
                    if not df.empty:
                        df.to_sql(table_name, conn, if_exists="append", index=False)
                elif not df.empty or not exists:
                    df.to_sql(table_name, conn, if_exists=if_exists, index=False)
                conn.commit()

    def replace_rows_by_column(
        self,
        df: pd.DataFrame,
        table_name: str,
        filter_column: str,
        filter_value: Any,
    ) -> None:
        """Atomically replace only rows matching `filter_column = filter_value` inside one transaction."""
        _validate_identifier(table_name, "table name")
        _validate_identifier(filter_column, "filter column")
        for col in df.columns:
            _validate_identifier(str(col), "column name")
        self.ensure_schema()

        if self._using_postgres and self._engine is not None:
            from sqlalchemy import text

            with self._engine.begin() as conn:
                conn.execute(
                    text(f"DELETE FROM {table_name} WHERE {filter_column} = :val"),
                    {"val": filter_value},
                )
                if not df.empty:
                    df.to_sql(
                        table_name,
                        conn,
                        if_exists="append",
                        index=False,
                        method="multi",
                        chunksize=500,
                    )
        else:
            with self._sqlite_connect(write=True) as conn:
                conn.execute(
                    f"DELETE FROM {table_name} WHERE {filter_column} = ?",
                    (filter_value,),
                )
                if not df.empty:
                    df.to_sql(table_name, conn, if_exists="append", index=False)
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

        # Normalize NaN/NaT, NumPy scalars, and Timestamp/datetime values for psycopg2 and sqlite3
        records = [
            {c: _normalize_sql_value(v, self._using_postgres) for c, v in zip(cols, row)}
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
            with self._sqlite_connect(write=True) as conn:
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
                with self._sqlite_connect(write=False) as conn:
                    result = pd.read_sql_query(sql_query, conn)
            self.last_error = None
            return result
        except Exception as exc:
            self.last_error = str(exc)
            logger.warning("Query failed (%s): %s", sql_query, exc)
            return pd.DataFrame()

