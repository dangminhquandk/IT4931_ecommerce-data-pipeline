"""
HDFS 3-Tier Storage Manager & Parquet/Snappy Optimization Engine (Core 1).
Reference:
- Proposal Section III.1:
  - Raw Data Layer: CSV / JSON on HDFS (Block size = 128MB, Replication factor = 1)
  - Refined Data Layer: Columnar Parquet + Snappy compression, configurable Row Group size
  - Partitioned Data Layer:
    * Transactions: partitioned by `year=/month=/`
    * Clickstream: partitioned by `year=/month=/event_type=/`
- IT4931 Note 3 (HDFS & Data Formats):
  - WORM (Write-Once-Read-Many) & Append-Only immutability
  - Avoiding Small Files Problem on NameNode RAM by coalescing partition outputs
  - Parquet internal parameters: `parquet.block.size` (Row Group size), `parquet.page.size` (1MB),
    `parquet.enable.dictionary` (true), `parquet.compression` (SNAPPY), Footer statistics (min/max)
"""

from __future__ import annotations

import json
import logging
import os
import shutil
import time
import uuid
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd
import psutil
import pyarrow as pa
import pyarrow.parquet as pq

from src.config import HDFS_CONFIG, LOCAL_DATA_DIR, HDFSConfig

logger = logging.getLogger(__name__)

VALID_ORDER_STATUSES = ("Completed", "Processing", "Cancelled", "Returned", "Refunded")
STATUS_PRIORITY: Dict[str, int] = {
    "Refunded": 5,
    "Returned": 4,
    "Cancelled": 3,
    "Completed": 2,
    "Processing": 1,
}
MIN_VALID_YEAR = 2015
MAX_VALID_YEAR = 2026
MAX_REASONABLE_PRICE = 100_000.0
MAX_QUARANTINE_SAMPLES = 500
MAX_SAMPLES_PER_REASON = 100


def _decode_stat_val(val: Any) -> Any:
    if isinstance(val, bytes):
        return val.decode("utf-8", errors="ignore")
    return val


def _row_group_matches_filters(
    rg_meta: Any,
    col_index: Dict[str, int],
    filters: Optional[List[Tuple[str, str, Any]]],
) -> bool:
    """Evaluate Parquet Row Group min/max statistics against simple pushdown predicates."""
    if not filters:
        return True
    for col, op, target in filters:
        if col not in col_index:
            continue
        stats = rg_meta.column(col_index[col]).statistics
        if stats is None or not stats.has_min_max:
            continue
        rg_min = _decode_stat_val(stats.min)
        rg_max = _decode_stat_val(stats.max)
        try:
            if op == "==":
                if target < rg_min or target > rg_max:
                    return False
            elif op == ">":
                if rg_max <= target:
                    return False
            elif op == ">=":
                if rg_max < target:
                    return False
            elif op == "<":
                if rg_min >= target:
                    return False
            elif op == "<=":
                if rg_min > target:
                    return False
            elif op == "in" and isinstance(target, (list, tuple, set)) and target:
                if all(t < rg_min or t > rg_max for t in target):
                    return False
        except TypeError:
            # Incompatible comparison types: conservatively keep the row group
            continue
    return True


def measure_parquet_scan_stats(
    parquet_files: List[Path],
    projected_columns: List[str],
    filters: Optional[List[Tuple[str, str, Any]]] = None,
) -> Tuple[float, int, int, int]:
    """
    Measure exact compressed bytes read and rows scanned from Parquet Footer metadata
    after applying Column Projection and Row Group min/max Predicate Pushdown.
    Returns `(bytes_read_mb, rows_scanned, row_groups_scanned, row_groups_total)`.
    """
    total_bytes = 0
    rows_scanned = 0
    rgs_scanned = 0
    rgs_total = 0

    for fpath in parquet_files:
        pf = pq.ParquetFile(fpath)
        meta = pf.metadata
        col_index = {meta.schema.column(i).name: i for i in range(meta.num_columns)}
        # Include Parquet footer/metadata overhead conservatively
        total_bytes += meta.serialized_size

        for rg_i in range(meta.num_row_groups):
            rgs_total += 1
            rg = meta.row_group(rg_i)
            if not _row_group_matches_filters(rg, col_index, filters):
                continue
            rgs_scanned += 1
            rows_scanned += rg.num_rows
            for col in projected_columns:
                if col in col_index:
                    total_bytes += rg.column(col_index[col]).total_compressed_size

    return total_bytes / (1024 * 1024), rows_scanned, rgs_scanned, rgs_total


def _atomic_replace_directory(staging_dir: Path, target_dir: Path) -> None:
    """
    Atomically swap `staging_dir` into `target_dir` so a mid-write crash never wipes
    existing Partitioned Parquet data. Rolls back automatically if the swap fails.
    """
    backup_dir = target_dir.with_name(f".{target_dir.name}.bak_{uuid.uuid4().hex[:8]}")
    had_existing = target_dir.exists()
    try:
        if had_existing:
            target_dir.rename(backup_dir)
        staging_dir.rename(target_dir)
    except Exception:
        if had_existing and backup_dir.exists() and not target_dir.exists():
            backup_dir.rename(target_dir)
        raise
    else:
        if backup_dir.exists():
            shutil.rmtree(backup_dir, ignore_errors=True)


def _format_quarantine_samples(
    df: pd.DataFrame,
    source_layer: str,
    reason: str,
    key_col: str,
    max_samples: int = MAX_SAMPLES_PER_REASON,
) -> List[Dict[str, Any]]:
    if df.empty:
        return []
    sample_df = df.head(max_samples)
    rows: List[Dict[str, Any]] = []
    for rec in sample_df.to_dict(orient="records"):
        key_val = rec.get(key_col)
        rows.append(
            {
                "source_layer": source_layer,
                "rejection_reason": reason,
                "record_key": None if pd.isna(key_val) else str(key_val)[:128],
                "raw_payload": str(
                    {k: (None if pd.isna(v) else v) for k, v in rec.items() if k != "event_ts"}
                )[:1000],
            }
        )
    return rows


def build_spark_session(
    app_name: str = "IT4931-Ecommerce-Pipeline",
    hdfs_config: HDFSConfig = HDFS_CONFIG,
    enable_cbo: bool = True,
) -> Any:
    """
    Create and configure a PySpark SparkSession with:
    - HDFS Block Size = 128MB & Replication Factor = 1
    - Parquet Snappy Compression, Row Group Size, Page Size & Dictionary Encoding
    - Spark Catalyst Optimizer & Cost-Based Optimizer (CBO) enabled
    """
    from pyspark.sql import SparkSession

    master_url = os.getenv("SPARK_MASTER_URL", "").strip()
    builder = (
        SparkSession.builder.appName(app_name)
        # Enforce UTC so F.to_timestamp() on naive UTC strings matches F.current_timestamp()
        .config("spark.sql.session.timeZone", "UTC")
        # HDFS Configurations (Proposal Section III.1 & Note 3)
        .config("spark.hadoop.dfs.blocksize", str(hdfs_config.block_size_bytes))
        .config("spark.hadoop.dfs.replication", str(hdfs_config.replication_factor))
        # Parquet Configurations (Note 3 Slide 43)
        .config("spark.sql.parquet.compression.codec", hdfs_config.parquet_compression)
        .config("spark.hadoop.parquet.block.size", str(hdfs_config.parquet_row_group_size_bytes))
        .config("spark.hadoop.parquet.page.size", str(hdfs_config.parquet_page_size_bytes))
        .config(
            "spark.hadoop.parquet.dictionary.page.size",
            str(hdfs_config.parquet_dictionary_page_size_bytes),
        )
        .config(
            "spark.hadoop.parquet.enable.dictionary",
            str(hdfs_config.parquet_enable_dictionary).lower(),
        )
        # Catalyst & Cost-Based Optimizer (CBO) + Predicate Pushdown + Partition Pruning
        .config("spark.sql.cbo.enabled", str(enable_cbo).lower())
        .config("spark.sql.cbo.joinReorder.enabled", str(enable_cbo).lower())
        .config("spark.sql.parquet.filterPushdown", "true")
        .config("spark.sql.hive.metastorePartitionPruning", "true")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "12")
    )
    # Only override Spark master when SPARK_MASTER_URL is explicitly configured;
    # otherwise respect spark-submit --master (e.g. spark://spark-master-service:7077)
    if master_url:
        builder = builder.master(master_url)

    if not hdfs_config.use_local_fs:
        builder = builder.config("spark.hadoop.fs.defaultFS", hdfs_config.namenode_uri)

    return builder.getOrCreate()


class HDFSStorageManager:
    """
    Manages the 3-Layer HDFS Storage Architecture:
      1. Raw Data Layer (CSV / JSON)
      2. Refined Data Layer (Cleaned Unpartitioned Parquet + Snappy)
      3. Partitioned Data Layer (Cleaned Partitioned Parquet + Snappy: year=/month=/ & event_type=)
    Supports both distributed PySpark execution and PyArrow/Pandas execution.
    """

    def __init__(self, config: HDFSConfig = HDFS_CONFIG) -> None:
        self.config = config
        self.last_quarantine_df: pd.DataFrame = pd.DataFrame(
            columns=["source_layer", "rejection_reason", "record_key", "raw_payload"]
        )

    # -------------------------------------------------------------------------
    # PySpark Distributed Implementation (HDFS Cluster / Spark Master-Worker)
    # -------------------------------------------------------------------------
    def transform_raw_to_refined_and_partitioned_spark(
        self,
        spark: Any,
        raw_tx_csv_path: str | None = None,
        raw_prod_csv_path: str | None = None,
        raw_click_json_path: str | None = None,
    ) -> pd.DataFrame:
        """
        Execute the full Raw -> Refined -> Partitioned pipeline on Apache Spark:
        1. Reads raw CSV transactions & products catalog from HDFS Raw Layer.
        2. Cleanses dirty data (Veracity: required keys, UTC-aware timestamp & year range,
           finite Price bounds, Order_Status enum, catalog-backed Category imputation,
           and deterministic Order_ID deduplication via Window priority/recency).
        3. Writes Unpartitioned Parquet (Snappy) to Refined Layer (`/data/refined/...`).
        4. Writes Partitioned Parquet (`year=/month=/`) to Partitioned Layer (`/data/partitioned/...`).
        5. Processes Clickstream JSON logs into Partitioned Parquet (`year=/month=/event_type=/`).
        """
        from pyspark.sql import Window, functions as F
        from pyspark.sql.types import DoubleType, StringType, StructField, StructType

        tx_src = raw_tx_csv_path or self.config.raw_transactions_csv_path
        prod_src = raw_prod_csv_path or self.config.raw_products_csv_path
        click_src = raw_click_json_path or self.config.raw_clickstream_json_path

        tx_schema = StructType(
            [
                StructField("Order_ID", StringType(), True),
                StructField("Customer_ID", StringType(), True),
                StructField("Product_ID", StringType(), True),
                StructField("Price", DoubleType(), True),
                StructField("Category", StringType(), True),
                StructField("Order_Status", StringType(), True),
                StructField("Timestamp", StringType(), True),
            ]
        )

        raw_df = spark.read.csv(tx_src, header=True, schema=tx_schema)
        prod_df = spark.read.csv(prod_src, header=True, inferSchema=True)
        total_raw = raw_df.count()
        quarantine_samples: List[Dict[str, Any]] = []

        def _collect_spark_quarantine(bad_df: Any, reason: str, key_col: str) -> None:
            try:
                sample_pdf = bad_df.limit(MAX_SAMPLES_PER_REASON).toPandas()
                if not sample_pdf.empty:
                    quarantine_samples.extend(
                        _format_quarantine_samples(sample_pdf, "batch_etl", reason, key_col)
                    )
            except Exception as exc:
                logger.warning("Failed to sample Spark quarantine records for %s: %s", reason, exc)

        # 1. Required keys check
        missing_key_cond = (
            F.col("Order_ID").isNull()
            | (F.trim(F.col("Order_ID")) == "")
            | F.col("Customer_ID").isNull()
            | (F.trim(F.col("Customer_ID")) == "")
            | F.col("Product_ID").isNull()
            | (F.trim(F.col("Product_ID")) == "")
        )
        missing_key_df = raw_df.filter(missing_key_cond)
        missing_key_count = missing_key_df.count()
        if missing_key_count > 0:
            _collect_spark_quarantine(missing_key_df, "missing_required_key", "Order_ID")
        keyed_df = raw_df.filter(~missing_key_cond)
        after_keys = total_raw - missing_key_count

        # 2. Timestamp validity & year range check (strips optional ' UTC' suffix and normalizes persisted Timestamp)
        ts_clean_df = keyed_df.withColumn(
            "event_ts",
            F.to_timestamp(
                F.regexp_replace(F.trim(F.col("Timestamp")), r"\s+UTC$", ""),
                "yyyy-MM-dd HH:mm:ss",
            ),
        )
        invalid_ts_cond = (
            F.col("event_ts").isNull()
            | (F.year("event_ts") < MIN_VALID_YEAR)
            | (F.year("event_ts") > MAX_VALID_YEAR)
        )
        invalid_ts_df = ts_clean_df.filter(invalid_ts_cond)
        invalid_ts_count = invalid_ts_df.count()
        if invalid_ts_count > 0:
            _collect_spark_quarantine(invalid_ts_df, "invalid_or_out_of_range_timestamp", "Order_ID")
        valid_ts_df = ts_clean_df.filter(~invalid_ts_cond)
        after_ts = after_keys - invalid_ts_count

        # 3. Price validity check (finite, > 0, <= MAX_REASONABLE_PRICE)
        invalid_price_cond = (
            F.col("Price").isNull()
            | F.isnan(F.col("Price"))
            | (F.col("Price") <= 0)
            | (F.col("Price") > MAX_REASONABLE_PRICE)
        )
        invalid_price_df = valid_ts_df.filter(invalid_price_cond)
        invalid_price_count = invalid_price_df.count()
        if invalid_price_count > 0:
            _collect_spark_quarantine(invalid_price_df, "invalid_or_outlier_price", "Order_ID")
        valid_price_df = valid_ts_df.filter(~invalid_price_cond)
        after_price = after_ts - invalid_price_count

        # 4. Order_Status enum check (trim whitespace to match PyArrow ETL)
        trimmed_status_df = valid_price_df.withColumn("Order_Status", F.trim(F.col("Order_Status")))
        invalid_status_cond = F.col("Order_Status").isNull() | (
            ~F.col("Order_Status").isin(list(VALID_ORDER_STATUSES))
        )
        invalid_status_df = trimmed_status_df.filter(invalid_status_cond)
        invalid_status_count = invalid_status_df.count()
        if invalid_status_count > 0:
            _collect_spark_quarantine(invalid_status_df, "invalid_order_status", "Order_ID")
        valid_status_df = trimmed_status_df.filter(~invalid_status_cond)
        after_status = after_price - invalid_status_count

        # 5. Catalog-backed Category imputation (fallback to 'uncategorized', never smartphone)
        missing_cat_count = valid_status_df.filter(
            F.col("Category").isNull() | (F.trim(F.col("Category")) == "")
        ).count()
        prod_cat_lookup = prod_df.select(
            F.col("Product_ID").alias("_lookup_prod_id"),
            F.col("Category").alias("_catalog_category"),
        ).dropDuplicates(["_lookup_prod_id"])
        joined_df = valid_status_df.join(
            F.broadcast(prod_cat_lookup),
            valid_status_df["Product_ID"] == prod_cat_lookup["_lookup_prod_id"],
            how="left",
        )
        orphan_df = joined_df.filter(F.col("_lookup_prod_id").isNull())
        orphan_prod_count = orphan_df.count()
        if orphan_prod_count > 0:
            _collect_spark_quarantine(
                orphan_df.drop("_lookup_prod_id", "_catalog_category"),
                "orphan_product_id_retained",
                "Product_ID",
            )
        imputed_cat_df = joined_df.withColumn(
            "Category",
            F.when(
                F.col("Category").isNull() | (F.trim(F.col("Category")) == ""),
                F.coalesce(F.col("_catalog_category"), F.lit("uncategorized")),
            ).otherwise(F.col("Category")),
        ).drop("_lookup_prod_id", "_catalog_category")

        # 6. Deterministic Order_ID deduplication (status priority desc, event_ts desc)
        prio_expr = (
            F.when(F.col("Order_Status") == "Refunded", 5)
            .when(F.col("Order_Status") == "Returned", 4)
            .when(F.col("Order_Status") == "Cancelled", 3)
            .when(F.col("Order_Status") == "Completed", 2)
            .otherwise(1)
        )
        dedup_win = Window.partitionBy("Order_ID").orderBy(prio_expr.desc(), F.col("event_ts").desc())
        ranked_df = imputed_cat_df.withColumn("_rn", F.row_number().over(dedup_win))
        dup_df = ranked_df.filter(F.col("_rn") > 1).drop("_rn")
        dedup_df = ranked_df.filter(F.col("_rn") == 1).drop("_rn")
        clean_count = dedup_df.count()
        dup_filtered = max(0, after_status - clean_count)
        if dup_filtered > 0:
            _collect_spark_quarantine(dup_df, "duplicate_order_id_superseded", "Order_ID")

        self.last_quarantine_df = (
            pd.DataFrame(quarantine_samples[:MAX_QUARANTINE_SAMPLES])
            if quarantine_samples
            else pd.DataFrame(columns=["source_layer", "rejection_reason", "record_key", "raw_payload"])
        )

        # Overwrite persisted Timestamp with normalized 'yyyy-MM-dd HH:mm:ss' (no trailing ' UTC')
        enriched_df = (
            dedup_df.withColumn("Timestamp", F.date_format(F.col("event_ts"), "yyyy-MM-dd HH:mm:ss"))
            .withColumn("year", F.year("event_ts"))
            .withColumn("month", F.month("event_ts"))
        )

        # 2. Refined Data Layer: Unpartitioned Parquet + Snappy (coalesced to prevent small files)
        (
            enriched_df.drop("event_ts")
            .coalesce(4)
            .write.mode("overwrite")
            .option("compression", self.config.parquet_compression)
            .option("parquet.block.size", self.config.parquet_row_group_size_bytes)
            .parquet(self.config.refined_transactions_unpartitioned_path)
        )

        # 3. Partitioned Data Layer: Partitioned by year=/month=/
        (
            enriched_df.drop("event_ts")
            .repartition("year", "month")
            .write.mode("overwrite")
            .partitionBy("year", "month")
            .option("compression", self.config.parquet_compression)
            .option("parquet.block.size", self.config.parquet_row_group_size_bytes)
            .parquet(self.config.partitioned_transactions_path)
        )

        # Transform Products Catalog to Refined Parquet
        (
            prod_df.coalesce(1)
            .write.mode("overwrite")
            .option("compression", self.config.parquet_compression)
            .parquet(self.config.refined_products_parquet_path)
        )

        # Transform Clickstream JSON logs to Partitioned Parquet (year=/month=/event_type=/)
        try:
            click_df = spark.read.json(click_src)
            click_enriched = (
                click_df.withColumn(
                    "event_ts",
                    F.to_timestamp(
                        F.regexp_replace(F.trim(F.col("timestamp")), r"\s+UTC$", ""),
                        "yyyy-MM-dd HH:mm:ss",
                    ),
                )
                .filter(
                    F.col("event_ts").isNotNull()
                    & F.col("event_type").isNotNull()
                    & (F.trim(F.col("event_type")) != "")
                )
                .withColumn("year", F.year("event_ts"))
                .withColumn("month", F.month("event_ts"))
                .drop("event_ts")
            )
            (
                click_enriched.repartition("year", "month", "event_type")
                .write.mode("overwrite")
                .partitionBy("year", "month", "event_type")
                .option("compression", self.config.parquet_compression)
                .parquet(self.config.partitioned_clickstream_path)
            )
        except Exception as exc:
            logger.error("Clickstream JSON batch transform failed at %s: %s", click_src, exc)

        denom = max(1, total_raw)
        quality_rows = [
            {
                "check_name": "Missing Required Keys Filter",
                "raw_records_count": total_raw,
                "invalid_records_filtered": missing_key_count,
                "clean_records_retained": after_keys,
                "defect_rate_pct": round(missing_key_count * 100.0 / denom, 3),
                "resolution_method": "Quarantined rows with NULL/blank Order_ID, Customer_ID, or Product_ID",
            },
            {
                "check_name": "Invalid/Out-of-Range Timestamp Filter",
                "raw_records_count": total_raw,
                "invalid_records_filtered": invalid_ts_count,
                "clean_records_retained": after_ts,
                "defect_rate_pct": round(invalid_ts_count * 100.0 / denom, 3),
                "resolution_method": f"Dropped unparseable timestamps or year outside [{MIN_VALID_YEAR}, {MAX_VALID_YEAR}]",
            },
            {
                "check_name": "Invalid/Negative/Outlier Price Filter",
                "raw_records_count": total_raw,
                "invalid_records_filtered": invalid_price_count,
                "clean_records_retained": after_price,
                "defect_rate_pct": round(invalid_price_count * 100.0 / denom, 3),
                "resolution_method": f"Filtered NULL, NaN, <= 0, or > {MAX_REASONABLE_PRICE:,.0f} Price",
            },
            {
                "check_name": "Invalid Order_Status Enum Filter",
                "raw_records_count": total_raw,
                "invalid_records_filtered": invalid_status_count,
                "clean_records_retained": after_status,
                "defect_rate_pct": round(invalid_status_count * 100.0 / denom, 3),
                "resolution_method": "Quarantined records outside allowed 5 Order_Status values",
            },
            {
                "check_name": "Missing Category Imputation (Catalog)",
                "raw_records_count": total_raw,
                "invalid_records_filtered": missing_cat_count,
                "clean_records_retained": after_status,
                "defect_rate_pct": round(missing_cat_count * 100.0 / denom, 3),
                "resolution_method": "Imputed via products_catalog LEFT JOIN (fallback: 'uncategorized')",
            },
            {
                "check_name": "Orphan Product_ID Flag (Audit)",
                "raw_records_count": total_raw,
                "invalid_records_filtered": orphan_prod_count,
                "clean_records_retained": after_status,
                "defect_rate_pct": round(orphan_prod_count * 100.0 / denom, 3),
                "resolution_method": "Retained for revenue audit; preserved via LEFT JOIN in Top 10",
            },
            {
                "check_name": "Duplicate Order_ID Deduplication",
                "raw_records_count": total_raw,
                "invalid_records_filtered": dup_filtered,
                "clean_records_retained": clean_count,
                "defect_rate_pct": round(dup_filtered * 100.0 / denom, 3),
                "resolution_method": "Kept highest Order_Status priority & latest timestamp via Spark Window",
            },
        ]
        return pd.DataFrame(quality_rows)

    def _hadoop_dir_stats(self, spark: Any, uri: str, suffix: str) -> Tuple[float, int]:
        """Compute `(total_size_mb, file_count)` for files matching `suffix` via Hadoop FileSystem API."""
        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        hpath = jvm.org.apache.hadoop.fs.Path(uri)
        fs = hpath.getFileSystem(hconf)
        if not fs.exists(hpath):
            return 0.0, 0
        total_bytes = 0
        file_count = 0
        files_iter = fs.listFiles(hpath, True)
        while files_iter.hasNext():
            status = files_iter.next()
            name = str(status.getPath().getName())
            if name.endswith(suffix):
                total_bytes += int(status.getLen())
                file_count += 1
        return total_bytes / (1024 * 1024), file_count

    def compute_storage_comparison_spark(self, spark: Any) -> pd.DataFrame:
        """Measure actual 3-layer HDFS storage footprint & compression ratios using Hadoop FileSystem."""
        raw_size_mb, raw_files = self._hadoop_dir_stats(
            spark, self.config.raw_transactions_csv_path, ".csv"
        )
        unpart_size_mb, unpart_files = self._hadoop_dir_stats(
            spark, self.config.refined_transactions_unpartitioned_path, ".parquet"
        )
        part_size_mb, part_files = self._hadoop_dir_stats(
            spark, self.config.partitioned_transactions_path, ".parquet"
        )

        unpart_ratio = round(raw_size_mb / unpart_size_mb, 2) if unpart_size_mb > 0 else 0.0
        part_ratio = round(raw_size_mb / part_size_mb, 2) if part_size_mb > 0 else 0.0

        return pd.DataFrame(
            [
                {
                    "storage_layer": "1. Raw Data Layer (CSV Baseline)",
                    "format_name": "CSV (Row-oriented Text)",
                    "compression_codec": "NONE (Uncompressed)",
                    "partition_strategy": "Unpartitioned (/data/raw/transactions_csv)",
                    "total_size_mb": round(raw_size_mb, 2),
                    "compression_ratio": 1.00,
                    "file_count": max(1, raw_files),
                    "avg_file_size_mb": round(raw_size_mb / max(1, raw_files), 2),
                    "hdfs_block_size_mb": self.config.block_size_bytes // (1024 * 1024),
                    "notes": "Baseline WORM Master Dataset; requires full row scan on queries.",
                },
                {
                    "storage_layer": "2. Refined Data Layer (Unpartitioned Parquet)",
                    "format_name": "Apache Parquet (Columnar)",
                    "compression_codec": "SNAPPY + Dictionary",
                    "partition_strategy": "Unpartitioned (/data/refined/transactions_parquet_unpartitioned)",
                    "total_size_mb": round(unpart_size_mb, 2),
                    "compression_ratio": unpart_ratio,
                    "file_count": unpart_files,
                    "avg_file_size_mb": round(unpart_size_mb / max(1, unpart_files), 2),
                    "hdfs_block_size_mb": self.config.block_size_bytes // (1024 * 1024),
                    "notes": "Columnar projection + Row Group min/max Predicate Pushdown.",
                },
                {
                    "storage_layer": "3. Partitioned Data Layer (Optimized Parquet)",
                    "format_name": "Apache Parquet (Columnar)",
                    "compression_codec": "SNAPPY + Dictionary",
                    "partition_strategy": "Partitioned by year=/month=/ (/data/partitioned/...)",
                    "total_size_mb": round(part_size_mb, 2),
                    "compression_ratio": part_ratio,
                    "file_count": part_files,
                    "avg_file_size_mb": round(part_size_mb / max(1, part_files), 2),
                    "hdfs_block_size_mb": self.config.block_size_bytes // (1024 * 1024),
                    "notes": "Combines Partition Pruning (year/month) + Predicate Pushdown.",
                },
            ]
        )

    def evaluate_row_group_sizes_spark(self, spark: Any) -> pd.DataFrame:
        """
        Evaluate Parquet Row Group sizes (32, 64, 128, 256 MB) directly on Spark/HDFS
        by writing the refined dataset with varying `parquet.block.size` and timing a selective scan.
        """
        from pyspark.sql import functions as F

        expected_cols = [
            "row_group_size_mb",
            "write_time_sec",
            "storage_size_mb",
            "avg_query_time_sec",
            "scan_volume_mb",
            "memory_peak_mb",
            "hdfs_block_alignment",
        ]
        src_df = spark.read.parquet(self.config.refined_transactions_unpartitioned_path)
        if src_df.limit(1).count() == 0:
            return pd.DataFrame(columns=expected_cols)

        jvm = spark._jvm
        hconf = spark._jsc.hadoopConfiguration()
        exp_root = f"{self.config.root_uri}/refined/_rowgroup_experiments_spark_{uuid.uuid4().hex[:8]}"
        row_group_targets = [
            (32, "4 RGs / 128MB block (high metadata overhead)"),
            (64, "2 RGs / 128MB block (balanced parallel scan)"),
            (128, "1:1 with 128MB HDFS block (optimal locality)"),
            (256, "> 128MB block (cross-node split risk)"),
        ]
        proc = psutil.Process(os.getpid())
        results: List[Dict[str, Any]] = []

        try:
            for rg_mb, alignment_note in row_group_targets:
                target_uri = f"{exp_root}/rg_{rg_mb}mb"
                rg_bytes = rg_mb * 1024 * 1024
                t0 = time.perf_counter()
                (
                    src_df.coalesce(1)
                    .write.mode("overwrite")
                    .option("compression", self.config.parquet_compression)
                    .option("parquet.block.size", str(rg_bytes))
                    .parquet(target_uri)
                )
                write_time = time.perf_counter() - t0
                size_mb, _ = self._hadoop_dir_stats(spark, target_uri, ".parquet")

                # Warm-up + 2 timed selective queries
                q_fn = lambda: (
                    spark.read.parquet(target_uri)
                    .select("Category", "Price", "Order_Status")
                    .filter((F.col("Price") > 500.0) & (F.col("Order_Status") == "Completed"))
                    .count()
                )
                _ = q_fn()
                q_times = []
                for _ in range(2):
                    qt0 = time.perf_counter()
                    _ = q_fn()
                    q_times.append(time.perf_counter() - qt0)
                avg_q_time = sum(q_times) / len(q_times)
                mem_mb = proc.memory_info().rss / (1024 * 1024)
                detail = (
                    f"{alignment_note} [dataset {size_mb:.1f}MB < {rg_mb}MB]"
                    if size_mb < rg_mb
                    else alignment_note
                )
                results.append(
                    {
                        "row_group_size_mb": rg_mb,
                        "write_time_sec": round(write_time, 3),
                        "storage_size_mb": round(size_mb, 2),
                        "avg_query_time_sec": round(avg_q_time, 4),
                        "scan_volume_mb": round(size_mb, 3),
                        "memory_peak_mb": round(mem_mb, 2),
                        "hdfs_block_alignment": detail[:110],
                    }
                )
        finally:
            try:
                root_path = jvm.org.apache.hadoop.fs.Path(exp_root)
                fs = root_path.getFileSystem(hconf)
                if fs.exists(root_path):
                    fs.delete(root_path, True)
            except Exception as exc:
                logger.warning("Cleanup of Spark rowgroup experiment dir failed: %s", exc)

        return pd.DataFrame(results, columns=expected_cols)

    # -------------------------------------------------------------------------
    # PyArrow Columnar Implementation (Fast Local & Standalone Execution)
    # -------------------------------------------------------------------------
    def transform_raw_to_refined_and_partitioned_pyarrow(
        self,
        raw_tx_csv_path: Path,
        raw_prod_csv_path: Path,
        raw_click_json_path: Path | None = None,
        base_data_dir: Path = LOCAL_DATA_DIR,
    ) -> Tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
        """
        Execute the hardened 3-Layer HDFS Storage Pipeline using PyArrow + Snappy:
        1. Raw Layer (`data/raw/`): CSV & JSON files.
        2. Refined Layer (`data/refined/`): Cleaned Unpartitioned Parquet + Snappy compression.
        3. Partitioned Layer (`data/partitioned/`): Atomically swapped partitioned Parquet.
        Populates `self.last_quarantine_df` with rejected/duplicate/anomaly sample records.
        Returns `(clean_transactions_df, data_quality_report_df, storage_comparison_df)`.
        """
        logger.info("Reading raw CSV transactions from %s...", raw_tx_csv_path)
        raw_df = pd.read_csv(
            raw_tx_csv_path,
            dtype={"Order_ID": str, "Customer_ID": str, "Product_ID": str},
        )
        prod_df = pd.read_csv(raw_prod_csv_path, dtype={"Product_ID": str})
        total_raw = len(raw_df)
        quarantine_samples: List[Dict[str, Any]] = []

        # 1. Required key columns check (Order_ID, Customer_ID, Product_ID)
        missing_key_mask = pd.Series(False, index=raw_df.index)
        for col in ("Order_ID", "Customer_ID", "Product_ID"):
            if col in raw_df.columns:
                missing_key_mask |= raw_df[col].isna() | (raw_df[col].astype(str).str.strip() == "")
            else:
                missing_key_mask |= True
        missing_key_count = int(missing_key_mask.sum())
        if missing_key_count > 0:
            quarantine_samples.extend(
                _format_quarantine_samples(
                    raw_df.loc[missing_key_mask], "batch_etl", "missing_required_key", "Order_ID"
                )
            )
        work_df = raw_df.loc[~missing_key_mask].copy()
        after_keys = len(work_df)

        # 2. Timestamp validity & range check (prevents IntCastingNaNError on NaT)
        ts_str = work_df["Timestamp"].astype(str).str.replace(r"\s+UTC$", "", regex=True).str.strip()
        ts_str = ts_str.where(work_df["Timestamp"].notna(), None)
        event_ts = pd.to_datetime(ts_str, errors="coerce")
        invalid_ts_mask = (
            event_ts.isna()
            | (event_ts.dt.year < MIN_VALID_YEAR)
            | (event_ts.dt.year > MAX_VALID_YEAR)
        )
        invalid_ts_count = int(invalid_ts_mask.sum())
        if invalid_ts_count > 0:
            quarantine_samples.extend(
                _format_quarantine_samples(
                    work_df.loc[invalid_ts_mask], "batch_etl", "invalid_or_out_of_range_timestamp", "Order_ID"
                )
            )
        work_df = work_df.loc[~invalid_ts_mask].copy()
        work_df["event_ts"] = event_ts.loc[~invalid_ts_mask]
        after_ts = len(work_df)

        # 3. Price validity check (finite numeric, > 0, <= MAX_REASONABLE_PRICE)
        price_num = pd.to_numeric(work_df["Price"], errors="coerce").replace([np.inf, -np.inf], np.nan)
        invalid_price_mask = price_num.isna() | (price_num <= 0) | (price_num > MAX_REASONABLE_PRICE)
        invalid_price_count = int(invalid_price_mask.sum())
        if invalid_price_count > 0:
            quarantine_samples.extend(
                _format_quarantine_samples(
                    work_df.loc[invalid_price_mask], "batch_etl", "invalid_or_outlier_price", "Order_ID"
                )
            )
        work_df = work_df.loc[~invalid_price_mask].copy()
        work_df["Price"] = price_num.loc[~invalid_price_mask].astype("float64")
        after_price = len(work_df)

        # 4. Order_Status enum validation
        status_clean = work_df["Order_Status"].astype(str).str.strip()
        invalid_status_mask = work_df["Order_Status"].isna() | (~status_clean.isin(VALID_ORDER_STATUSES))
        invalid_status_count = int(invalid_status_mask.sum())
        if invalid_status_count > 0:
            quarantine_samples.extend(
                _format_quarantine_samples(
                    work_df.loc[invalid_status_mask], "batch_etl", "invalid_order_status", "Order_ID"
                )
            )
        work_df = work_df.loc[~invalid_status_mask].copy()
        work_df["Order_Status"] = status_clean.loc[~invalid_status_mask]
        after_status = len(work_df)

        # 5. Catalog-backed Category imputation (never silently assigns 'electronics.smartphone')
        prod_cat_map = (
            prod_df.dropna(subset=["Product_ID"])
            .drop_duplicates(subset=["Product_ID"], keep="first")
            .set_index("Product_ID")["Category"]
            .to_dict()
        )
        missing_cat_mask = work_df["Category"].isna() | (
            work_df["Category"].astype(str).str.strip() == ""
        )
        missing_cat_count = int(missing_cat_mask.sum())
        if missing_cat_count > 0:
            imputed_vals = work_df.loc[missing_cat_mask, "Product_ID"].map(prod_cat_map).fillna("uncategorized")
            work_df["Category"] = work_df["Category"].astype(object)
            work_df.loc[missing_cat_mask, "Category"] = imputed_vals.to_numpy()

        orphan_mask = ~work_df["Product_ID"].isin(prod_cat_map)
        orphan_prod_count = int(orphan_mask.sum())
        if orphan_prod_count > 0:
            quarantine_samples.extend(
                _format_quarantine_samples(
                    work_df.loc[orphan_mask], "batch_etl", "orphan_product_id_retained", "Product_ID"
                )
            )

        # 6. Deterministic Order_ID deduplication: highest status priority, then latest event_ts
        if not work_df.empty:
            work_df["_status_prio"] = work_df["Order_Status"].map(STATUS_PRIORITY).fillna(0).astype("int8")
            work_df = work_df.sort_values(
                ["Order_ID", "_status_prio", "event_ts"], ascending=[True, False, False]
            )
            dup_mask = work_df.duplicated(subset=["Order_ID"], keep="first")
            dup_count = int(dup_mask.sum())
            if dup_count > 0:
                quarantine_samples.extend(
                    _format_quarantine_samples(
                        work_df.loc[dup_mask].drop(columns=["_status_prio"]),
                        "batch_etl",
                        "duplicate_order_id_superseded",
                        "Order_ID",
                    )
                )
            clean_df = work_df.loc[~dup_mask].drop(columns=["_status_prio"]).copy()
        else:
            dup_count = 0
            clean_df = work_df.copy()

        clean_count = len(clean_df)
        if not clean_df.empty:
            # Overwrite persisted Timestamp with normalized 'YYYY-MM-DD HH:MM:SS' (no trailing ' UTC')
            clean_df["Timestamp"] = clean_df["event_ts"].dt.strftime("%Y-%m-%d %H:%M:%S")
            clean_df["year"] = clean_df["event_ts"].dt.year.astype("int32")
            clean_df["month"] = clean_df["event_ts"].dt.month.astype("int32")
            # Sort by Category & Price within year/month so Parquet Row Group min/max statistics
            # enable high-efficiency Predicate Pushdown & Dictionary/RLE compression (Note 3 Slide 43)
            clean_df = clean_df.sort_values(
                ["year", "month", "Category", "Price"], ascending=[True, True, True, True]
            ).reset_index(drop=True)
        else:
            clean_df["year"] = pd.Series(dtype="int32")
            clean_df["month"] = pd.Series(dtype="int32")

        self.last_quarantine_df = (
            pd.DataFrame(quarantine_samples[:MAX_QUARANTINE_SAMPLES])
            if quarantine_samples
            else pd.DataFrame(columns=["source_layer", "rejection_reason", "record_key", "raw_payload"])
        )

        # 2. Write Refined Unpartitioned Parquet (Snappy compression, Dictionary encoding)
        refined_unpart_dir = base_data_dir / "refined" / "transactions_parquet_unpartitioned"
        refined_unpart_dir.mkdir(parents=True, exist_ok=True)
        unpart_file = refined_unpart_dir / "part-00000.snappy.parquet"

        tx_out_cols = [
            "Order_ID",
            "Customer_ID",
            "Product_ID",
            "Price",
            "Category",
            "Order_Status",
            "Timestamp",
            "year",
            "month",
        ]
        tx_arrow_schema = pa.schema(
            [
                ("Order_ID", pa.string()),
                ("Customer_ID", pa.string()),
                ("Product_ID", pa.string()),
                ("Price", pa.float64()),
                ("Category", pa.string()),
                ("Order_Status", pa.string()),
                ("Timestamp", pa.string()),
                ("year", pa.int32()),
                ("month", pa.int32()),
            ]
        )
        out_df = clean_df[tx_out_cols].copy()
        table = pa.Table.from_pandas(out_df, schema=tx_arrow_schema, preserve_index=False)

        # Align Parquet Row Group size (100,000 rows) across Unpartitioned and Partitioned outputs
        # so Q2 Predicate Pushdown benchmark is apples-to-apples (not confounded by 250k vs 32k RGs).
        aligned_rg_rows = 100_000
        tmp_unpart = unpart_file.with_name(f".{unpart_file.name}.tmp_{uuid.uuid4().hex[:8]}")
        pq.write_table(
            table,
            tmp_unpart,
            compression="snappy",
            use_dictionary=True,
            data_page_size=self.config.parquet_page_size_bytes,
            row_group_size=aligned_rg_rows,
            write_statistics=True,
        )
        tmp_unpart.replace(unpart_file)

        # Write Refined Products Catalog Parquet
        refined_prod_dir = base_data_dir / "refined" / "products_parquet"
        refined_prod_dir.mkdir(parents=True, exist_ok=True)
        prod_file = refined_prod_dir / "products_catalog.snappy.parquet"
        tmp_prod = prod_file.with_name(f".{prod_file.name}.tmp_{uuid.uuid4().hex[:8]}")
        pq.write_table(
            pa.Table.from_pandas(prod_df, preserve_index=False),
            tmp_prod,
            compression="snappy",
            use_dictionary=True,
            write_statistics=True,
        )
        tmp_prod.replace(prod_file)

        # 3. Write Partitioned Parquet atomically (Transactions partitioned by year=/month=/)
        part_tx_dir = base_data_dir / "partitioned" / "transactions_parquet_partitioned"
        part_tx_dir.parent.mkdir(parents=True, exist_ok=True)
        staging_tx_dir = part_tx_dir.with_name(f".{part_tx_dir.name}.staging_{uuid.uuid4().hex[:8]}")
        staging_tx_dir.mkdir(parents=True, exist_ok=True)
        try:
            if not out_df.empty:
                pq.write_to_dataset(
                    table,
                    root_path=str(staging_tx_dir),
                    partition_cols=["year", "month"],
                    compression="snappy",
                    use_dictionary=True,
                    write_statistics=True,
                    min_rows_per_group=aligned_rg_rows,
                    max_rows_per_group=aligned_rg_rows,
                )
            _atomic_replace_directory(staging_tx_dir, part_tx_dir)
        except Exception:
            shutil.rmtree(staging_tx_dir, ignore_errors=True)
            raise

        # 4. Write Partitioned Clickstream Parquet atomically (year=/month=/event_type=/)
        # Parse JSONL line-by-line so 1 corrupt line is quarantined without dropping the entire file.
        if raw_click_json_path and raw_click_json_path.exists():
            valid_json_records: List[Dict[str, Any]] = []
            malformed_json_count = 0
            with raw_click_json_path.open("r", encoding="utf-8", errors="replace") as fh:
                for line_no, raw_line in enumerate(fh, start=1):
                    stripped = raw_line.strip()
                    if not stripped:
                        continue
                    try:
                        parsed_obj = json.loads(stripped)
                        if isinstance(parsed_obj, dict):
                            valid_json_records.append(parsed_obj)
                        else:
                            raise ValueError("JSON line is not an object")
                    except (json.JSONDecodeError, ValueError):
                        malformed_json_count += 1
                        if malformed_json_count <= MAX_SAMPLES_PER_REASON:
                            quarantine_samples.append(
                                {
                                    "source_layer": "clickstream_etl",
                                    "rejection_reason": "malformed_json_line",
                                    "record_key": f"line_{line_no}"[:128],
                                    "raw_payload": stripped[:1000],
                                }
                            )
            if malformed_json_count > 0:
                logger.warning(
                    "Quarantined %d malformed JSON lines from %s (retained %d valid records).",
                    malformed_json_count,
                    raw_click_json_path,
                    len(valid_json_records),
                )
            click_df = pd.DataFrame(valid_json_records) if valid_json_records else pd.DataFrame()
            if not click_df.empty and {"timestamp", "event_type"}.issubset(click_df.columns):
                click_ts_str = (
                    click_df["timestamp"].astype(str).str.replace(r"\s+UTC$", "", regex=True).str.strip()
                )
                click_ts = pd.to_datetime(click_ts_str, errors="coerce")
                valid_click_mask = (
                    click_ts.notna()
                    & click_df["event_type"].notna()
                    & (click_df["event_type"].astype(str).str.strip() != "")
                )
                invalid_click_count = int((~valid_click_mask).sum())
                if invalid_click_count > 0:
                    quarantine_samples.extend(
                        _format_quarantine_samples(
                            click_df.loc[~valid_click_mask],
                            "clickstream_etl",
                            "invalid_clickstream_timestamp_or_type",
                            "event_id",
                        )
                    )
                click_valid = click_df.loc[valid_click_mask].copy()
                if not click_valid.empty:
                    click_valid["year"] = click_ts.loc[valid_click_mask].dt.year.astype("int32")
                    click_valid["month"] = click_ts.loc[valid_click_mask].dt.month.astype("int32")
                    part_click_dir = base_data_dir / "partitioned" / "clickstream_parquet_partitioned"
                    part_click_dir.parent.mkdir(parents=True, exist_ok=True)
                    staging_click = part_click_dir.with_name(
                        f".{part_click_dir.name}.staging_{uuid.uuid4().hex[:8]}"
                    )
                    staging_click.mkdir(parents=True, exist_ok=True)
                    try:
                        pq.write_to_dataset(
                            pa.Table.from_pandas(click_valid, preserve_index=False),
                            root_path=str(staging_click),
                            partition_cols=["year", "month", "event_type"],
                            compression="snappy",
                            use_dictionary=True,
                            write_statistics=True,
                        )
                        _atomic_replace_directory(staging_click, part_click_dir)
                    except Exception:
                        shutil.rmtree(staging_click, ignore_errors=True)
                        raise

        self.last_quarantine_df = (
            pd.DataFrame(quarantine_samples[:MAX_QUARANTINE_SAMPLES])
            if quarantine_samples
            else pd.DataFrame(columns=["source_layer", "rejection_reason", "record_key", "raw_payload"])
        )

        # Build sequential waterfall Data Quality Report (Veracity)
        denom = max(1, total_raw)
        quality_df = pd.DataFrame(
            [
                {
                    "check_name": "Missing Required Keys Filter",
                    "raw_records_count": total_raw,
                    "invalid_records_filtered": missing_key_count,
                    "clean_records_retained": after_keys,
                    "defect_rate_pct": round(missing_key_count * 100.0 / denom, 3),
                    "resolution_method": "Quarantined NULL/blank Order_ID, Customer_ID, or Product_ID",
                },
                {
                    "check_name": "Invalid/Out-of-Range Timestamp Filter",
                    "raw_records_count": total_raw,
                    "invalid_records_filtered": invalid_ts_count,
                    "clean_records_retained": after_ts,
                    "defect_rate_pct": round(invalid_ts_count * 100.0 / denom, 3),
                    "resolution_method": f"Dropped unparseable timestamps or year outside [{MIN_VALID_YEAR}, {MAX_VALID_YEAR}]",
                },
                {
                    "check_name": "Invalid/Negative/Outlier Price Filter",
                    "raw_records_count": total_raw,
                    "invalid_records_filtered": invalid_price_count,
                    "clean_records_retained": after_price,
                    "defect_rate_pct": round(invalid_price_count * 100.0 / denom, 3),
                    "resolution_method": f"Filtered NULL, NaN, Inf, <= 0, or > {MAX_REASONABLE_PRICE:,.0f} Price",
                },
                {
                    "check_name": "Invalid Order_Status Enum Filter",
                    "raw_records_count": total_raw,
                    "invalid_records_filtered": invalid_status_count,
                    "clean_records_retained": after_status,
                    "defect_rate_pct": round(invalid_status_count * 100.0 / denom, 3),
                    "resolution_method": "Quarantined values outside allowed 5 Order_Status enums",
                },
                {
                    "check_name": "Missing Category Imputation (Catalog)",
                    "raw_records_count": total_raw,
                    "invalid_records_filtered": missing_cat_count,
                    "clean_records_retained": after_status,
                    "defect_rate_pct": round(missing_cat_count * 100.0 / denom, 3),
                    "resolution_method": "Imputed via products_catalog lookup (fallback: 'uncategorized')",
                },
                {
                    "check_name": "Orphan Product_ID Flag (Audit)",
                    "raw_records_count": total_raw,
                    "invalid_records_filtered": orphan_prod_count,
                    "clean_records_retained": after_status,
                    "defect_rate_pct": round(orphan_prod_count * 100.0 / denom, 3),
                    "resolution_method": "Retained for audit; preserved via LEFT JOIN in Top 10",
                },
                {
                    "check_name": "Duplicate Order_ID Deduplication",
                    "raw_records_count": total_raw,
                    "invalid_records_filtered": dup_count,
                    "clean_records_retained": clean_count,
                    "defect_rate_pct": round(dup_count * 100.0 / denom, 3),
                    "resolution_method": "Kept highest Order_Status priority & latest timestamp",
                },
            ]
        )

        # Compute Storage Comparison Metrics across the 3 Layers
        raw_size_mb = raw_tx_csv_path.stat().st_size / (1024 * 1024)
        unpart_files = list(refined_unpart_dir.rglob("*.parquet"))
        unpart_size_mb = sum(f.stat().st_size for f in unpart_files) / (1024 * 1024)
        part_files = list(part_tx_dir.rglob("*.parquet"))
        part_size_mb = sum(f.stat().st_size for f in part_files) / (1024 * 1024)

        storage_comp_df = pd.DataFrame(
            [
                {
                    "storage_layer": "1. Raw Data Layer (CSV Baseline)",
                    "format_name": "CSV (Row-oriented Text)",
                    "compression_codec": "NONE (Uncompressed)",
                    "partition_strategy": "Unpartitioned (/data/raw/transactions_csv)",
                    "total_size_mb": round(raw_size_mb, 2),
                    "compression_ratio": 1.00,
                    "file_count": 1,
                    "avg_file_size_mb": round(raw_size_mb, 2),
                    "hdfs_block_size_mb": 128,
                    "notes": "Baseline WORM Master Dataset; requires full row scan on queries.",
                },
                {
                    "storage_layer": "2. Refined Data Layer (Unpartitioned Parquet)",
                    "format_name": "Apache Parquet (Columnar)",
                    "compression_codec": "SNAPPY + Dictionary",
                    "partition_strategy": "Unpartitioned (/data/refined/transactions_parquet_unpartitioned)",
                    "total_size_mb": round(unpart_size_mb, 2),
                    "compression_ratio": round(raw_size_mb / unpart_size_mb, 2) if unpart_size_mb > 0 else 0.0,
                    "file_count": len(unpart_files),
                    "avg_file_size_mb": round(unpart_size_mb / max(1, len(unpart_files)), 2),
                    "hdfs_block_size_mb": 128,
                    "notes": "Columnar projection + Row Group min/max Predicate Pushdown.",
                },
                {
                    "storage_layer": "3. Partitioned Data Layer (Optimized Parquet)",
                    "format_name": "Apache Parquet (Columnar)",
                    "compression_codec": "SNAPPY + Dictionary",
                    "partition_strategy": "Partitioned by year=/month=/ (/data/partitioned/...)",
                    "total_size_mb": round(part_size_mb, 2),
                    "compression_ratio": round(raw_size_mb / part_size_mb, 2) if part_size_mb > 0 else 0.0,
                    "file_count": len(part_files),
                    "avg_file_size_mb": round(part_size_mb / max(1, len(part_files)), 2),
                    "hdfs_block_size_mb": 128,
                    "notes": "Combines Partition Pruning (year/month) + Predicate Pushdown.",
                },
            ]
        )

        return clean_df, quality_df, storage_comp_df

    def evaluate_row_group_sizes(
        self,
        clean_df: pd.DataFrame,
        base_data_dir: Path = LOCAL_DATA_DIR,
    ) -> pd.DataFrame:
        """
        Empirical evaluation of Parquet Row Group Size (`parquet.block.size`)
        measuring true compressed bytes scanned from Parquet Footer metadata
        (Column Projection + Row Group min/max Predicate Pushdown).
        Tests 32MB, 64MB, 128MB (HDFS Block-aligned), and 256MB targets.
        """
        expected_cols = [
            "row_group_size_mb",
            "write_time_sec",
            "storage_size_mb",
            "avg_query_time_sec",
            "scan_volume_mb",
            "memory_peak_mb",
            "hdfs_block_alignment",
        ]
        if clean_df.empty:
            return pd.DataFrame(columns=expected_cols)

        exp_dir = base_data_dir / "refined" / "rowgroup_experiments"
        exp_dir.mkdir(parents=True, exist_ok=True)

        df_to_write = clean_df.drop(columns=["event_ts"], errors="ignore")
        arrow_table = pa.Table.from_pandas(df_to_write, preserve_index=False)
        total_rows = len(df_to_write)

        # Estimate uncompressed bytes per row to size row groups sensibly across dataset scales
        bytes_per_row = max(1.0, arrow_table.nbytes / max(1, total_rows))
        row_group_targets = [
            (32, "4 RGs / 128MB block (high metadata overhead)"),
            (64, "2 RGs / 128MB block (balanced parallel scan)"),
            (128, "1:1 with 128MB HDFS block (optimal locality)"),
            (256, "> 128MB block (cross-node split risk)"),
        ]

        results: List[Dict[str, Any]] = []
        proc = psutil.Process(os.getpid())
        projected_cols = ["Category", "Price", "Order_Status"]
        pushdown_filters = [("Price", ">", 500.0), ("Order_Status", "==", "Completed")]

        for rg_mb, alignment_note in row_group_targets:
            target_rows = int((rg_mb * 1024 * 1024) / bytes_per_row)
            rg_rows = max(1, min(total_rows, target_rows))
            target_file = exp_dir / f"tx_rg_{rg_mb}mb.snappy.parquet"
            try:
                t0 = time.perf_counter()
                pq.write_table(
                    arrow_table,
                    target_file,
                    compression="snappy",
                    use_dictionary=True,
                    row_group_size=rg_rows,
                    write_statistics=True,
                )
                write_time = time.perf_counter() - t0
                size_mb = target_file.stat().st_size / (1024 * 1024)

                # Warm-up read to reduce cold page-cache bias
                _ = pq.read_table(target_file, columns=projected_cols, filters=pushdown_filters)

                q_times = []
                for _ in range(3):
                    qt0 = time.perf_counter()
                    _ = pq.read_table(target_file, columns=projected_cols, filters=pushdown_filters)
                    q_times.append(time.perf_counter() - qt0)

                avg_q_time = sum(q_times) / len(q_times)
                scan_vol_mb, _, rgs_scanned, rgs_total = measure_parquet_scan_stats(
                    [target_file], projected_cols, pushdown_filters
                )
                mem_mb = proc.memory_info().rss / (1024 * 1024)

                if size_mb < rg_mb:
                    detail_note = (
                        f"{alignment_note} [{size_mb:.1f}MB < {rg_mb}MB; {rgs_scanned}/{rgs_total} RGs]"
                    )
                else:
                    detail_note = f"{alignment_note} [{rgs_scanned}/{rgs_total} RGs scanned]"
                detail_note = detail_note[:110]

                results.append(
                    {
                        "row_group_size_mb": rg_mb,
                        "write_time_sec": round(write_time, 3),
                        "storage_size_mb": round(size_mb, 2),
                        "avg_query_time_sec": round(avg_q_time, 4),
                        "scan_volume_mb": round(scan_vol_mb, 3),
                        "memory_peak_mb": round(mem_mb, 2),
                        "hdfs_block_alignment": detail_note,
                    }
                )
            finally:
                if target_file.exists():
                    target_file.unlink()

        return pd.DataFrame(results)

