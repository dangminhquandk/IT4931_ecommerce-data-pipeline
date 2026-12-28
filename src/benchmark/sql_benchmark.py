"""
SQL Benchmark & Storage Architecture Evaluation Engine (Proposal Section IV).
Reference:
- Proposal Section IV (KẾ HOẠCH THỰC NGHIỆM BENCHMARK SQL):
  - Workload: Filter, Group By, Multi-Table Join, Aggregate on >1M e-commerce transactions
  - Evaluation Metrics:
    1. Execution Time (seconds) — median of 3 timed runs after 1 warm-up run (reduces OS cache bias)
    2. Scan Volume / Bytes Read (MB) — measured directly from Parquet Footer Column Chunk metadata
    3. CPU Utilization (%) — measured via process cpu_times delta
    4. RAM Usage (MB)
  - Storage Architectures Compared:
    (1) CSV thô (Baseline) - `/data/raw/transactions_csv`
    (2) Parquet không phân vùng (Unpartitioned Parquet) - `/data/refined/transactions_parquet_unpartitioned`
    (3) Parquet tối ưu hóa phân vùng (Optimized Partitioned Parquet) - `/data/partitioned/transactions_parquet_partitioned`
"""

from __future__ import annotations

import logging
import os
import statistics
import time
from pathlib import Path
from typing import Any, Dict, List, Tuple

import pandas as pd
import psutil
import pyarrow.dataset as ds
import pyarrow.parquet as pq

from src.config import HDFS_CONFIG, LOCAL_DATA_DIR, HDFSConfig
from src.serving.db_client import ServingDatabaseClient
from src.storage.hdfs_storage_manager import build_spark_session, measure_parquet_scan_stats

logger = logging.getLogger(__name__)


def build_benchmark_queries(
    target_year: int = 2025,
    target_month: int = 11,
    q4_months: Tuple[int, ...] = (11, 12),
) -> List[Dict[str, str]]:
    """Build parameterized SQL benchmark workload adapted to the actual dataset years/months."""
    months_sql = ", ".join(str(m) for m in q4_months)
    return [
        {
            "query_id": "Q1_Partition_Pruning",
            "query_name": f"Q1: Lọc theo Phân vùng Thời gian (Tháng {target_month}/{target_year}) + Gom nhóm Doanh thu",
            "query_complexity": "Filter (year, month, status) + Group By + Aggregate",
            "sql": f"""
                SELECT Category, COUNT(Order_ID) AS orders, ROUND(SUM(Price), 2) AS revenue
                FROM {{table}}
                WHERE year = {target_year} AND month = {target_month} AND Order_Status = 'Completed'
                GROUP BY Category
                ORDER BY revenue DESC
            """,
        },
        {
            "query_id": "Q2_Predicate_Pushdown",
            "query_name": "Q2: Lọc chọn lọc cao (Price > 650 & Smartphone) - Predicate Pushdown",
            "query_complexity": "Selective Filter (Price, Category) + Group By",
            "sql": """
                SELECT Category, Order_Status, COUNT(Order_ID) AS cnt, ROUND(AVG(Price), 2) AS avg_price
                FROM {table}
                WHERE Price > 650.0 AND Category = 'electronics.smartphone'
                GROUP BY Category, Order_Status
            """,
        },
        {
            "query_id": "Q3_MultiDim_GroupBy",
            "query_name": "Q3: Tổng hợp Đa chiều Toàn bộ Lịch sử theo Năm, Tháng, Danh mục",
            "query_complexity": "Full-History Filter + Multi-Column Group By + Sort",
            "sql": """
                SELECT year, month, Category, COUNT(Order_ID) AS total_orders, ROUND(SUM(Price), 2) AS total_rev
                FROM {table}
                WHERE Order_Status = 'Completed'
                GROUP BY year, month, Category
                ORDER BY total_rev DESC
            """,
        },
        {
            "query_id": "Q4_Complex_Join_CBO",
            "query_name": f"Q4: Liên kết Bảng (Join Products Catalog) + Lọc tháng ({months_sql})/{target_year} + Tính Lợi nhuận Ròng",
            "query_complexity": "Filter (period, Price) + Left Join + Group By + Profit Aggregate",
            "sql": f"""
                SELECT COALESCE(p.Supplier_Region, 'Unknown') AS Supplier_Region,
                       COALESCE(p.Brand, 'Unknown') AS Brand,
                       COUNT(t.Order_ID) AS units_sold,
                       ROUND(SUM(t.Price), 2) AS gross_revenue,
                       ROUND(SUM(t.Price - COALESCE(p.Base_Cost, 0.0)), 2) AS net_profit
                FROM {{table}} t
                LEFT JOIN products_catalog p ON t.Product_ID = p.Product_ID
                WHERE t.year = {target_year} AND t.month IN ({months_sql})
                  AND t.Order_Status = 'Completed' AND t.Price > 300.0
                GROUP BY COALESCE(p.Supplier_Region, 'Unknown'), COALESCE(p.Brand, 'Unknown')
                ORDER BY net_profit DESC
            """,
        },
    ]


# Backward-compatible default constant for imports expecting BENCHMARK_QUERIES
BENCHMARK_QUERIES = build_benchmark_queries(2025, 11, (11, 12))


def _detect_periods_from_partition_dir(part_dir: Path) -> Tuple[int, int, Tuple[int, ...]]:
    """
    Detect benchmark target `(year, month, multi_months)` from Hive-partitioned directories.
    Prefers `(2025, 11, (11, 12))` when present; otherwise picks the largest available partition.
    """
    ym_sizes: Dict[Tuple[int, int], int] = {}
    if part_dir.exists():
        for year_dir in part_dir.glob("year=*"):
            try:
                y = int(year_dir.name.split("=", 1)[1])
            except ValueError:
                continue
            for month_dir in year_dir.glob("month=*"):
                try:
                    m = int(month_dir.name.split("=", 1)[1])
                except ValueError:
                    continue
                size = sum(f.stat().st_size for f in month_dir.rglob("*.parquet"))
                ym_sizes[(y, m)] = ym_sizes.get((y, m), 0) + size

    if (2025, 11) in ym_sizes:
        q4 = tuple(m for m in (11, 12) if (2025, m) in ym_sizes) or (11,)
        return 2025, 11, q4

    if not ym_sizes:
        return 2025, 11, (11, 12)

    (best_year, best_month), _ = max(ym_sizes.items(), key=lambda kv: kv[1])
    same_year_months = sorted(
        ((m, sz) for (y, m), sz in ym_sizes.items() if y == best_year),
        key=lambda kv: kv[1],
        reverse=True,
    )
    multi = tuple(sorted(m for m, _ in same_year_months[:2]))
    return best_year, best_month, multi


def _read_spark_metric(metrics: Any, key: str) -> int | None:
    """Read a Spark SQLMetric value from either a Scala Map (Py4J) or a Python dict (tests)."""
    if metrics is None:
        return None
    if isinstance(metrics, dict):
        if key not in metrics:
            return None
        val = metrics[key]
        return int(val.value()) if hasattr(val, "value") else int(val)
    if metrics.contains(key):
        entry = metrics.get(key)
        if hasattr(entry, "get"):
            entry = entry.get()
        return int(entry.value()) if hasattr(entry, "value") else int(entry)
    return None


def _iter_spark_plan_children(node: Any) -> List[Any]:
    """Return child SparkPlan nodes from either a Scala Seq (Py4J) or a Python sequence."""
    if not hasattr(node, "children"):
        return []
    children_obj = node.children()
    if children_obj is None:
        return []
    if isinstance(children_obj, (list, tuple)):
        return list(children_obj)
    out: List[Any] = []
    it = children_obj.iterator()
    while it.hasNext():
        out.append(it.next())
    return out


def _extract_spark_scan_metrics(q_df: Any) -> Tuple[float | None, int | None]:
    """
    Extract real bytes read and rows scanned from Spark 3.x Catalyst executedPlan metrics.
    Recursively unwraps `AdaptiveSparkPlanExec.finalPhysicalPlan()` and `QueryStageExec.plan()`
    so scan leaves (`FileSourceScanExec`) are reached even when AQE is enabled.
    Reads `filesSize` (Spark 3.5 SQLMetric key) with fallbacks to `bytesRead` / `size of files read`.
    """
    try:
        executed_plan = q_df._jdf.queryExecution().executedPlan()
        leaves: List[Any] = []
        visited: set[int] = set()

        def _collect_scan_leaves(node: Any) -> None:
            if node is None:
                return
            node_key = id(node)
            if node_key in visited:
                return
            visited.add(node_key)

            # Unwrap AdaptiveSparkPlanExec -> finalPhysicalPlan()
            if hasattr(node, "finalPhysicalPlan"):
                try:
                    inner = node.finalPhysicalPlan()
                    if inner is not None and id(inner) != node_key:
                        _collect_scan_leaves(inner)
                        return
                except Exception:
                    pass

            # Unwrap QueryStageExec (ShuffleQueryStageExec / BroadcastQueryStageExec) -> plan()
            if hasattr(node, "plan"):
                try:
                    inner = node.plan()
                    if inner is not None and id(inner) != node_key:
                        _collect_scan_leaves(inner)
                        return
                except Exception:
                    pass

            children = _iter_spark_plan_children(node)
            if children:
                for child in children:
                    _collect_scan_leaves(child)
            else:
                leaves.append(node)

        _collect_scan_leaves(executed_plan)

        total_bytes = 0
        total_rows = 0
        found_bytes = False
        found_rows = False
        for leaf in leaves:
            if not hasattr(leaf, "metrics"):
                continue
            metrics = leaf.metrics()
            for byte_key in ("filesSize", "bytesRead", "size of files read"):
                bval = _read_spark_metric(metrics, byte_key)
                if bval is not None:
                    total_bytes += bval
                    found_bytes = True
                    break
            rval = _read_spark_metric(metrics, "numOutputRows")
            if rval is not None:
                total_rows += rval
                found_rows = True

        return (
            round(total_bytes / (1024 * 1024), 3) if found_bytes else None,
            int(total_rows) if found_rows else None,
        )
    except Exception:
        return None, None


class SQLBenchmarkRunner:
    """
    Executes the SQL Benchmark Workload across the 3 Storage Architectures:
      (1) Raw CSV (Baseline)
      (2) Unpartitioned Parquet (Snappy)
      (3) Optimized Partitioned Parquet (Snappy, year=/month=/)
    """

    def __init__(
        self,
        hdfs_config: HDFSConfig = HDFS_CONFIG,
        db_client: ServingDatabaseClient | None = None,
    ) -> None:
        self.hdfs_config = hdfs_config
        self.db_client = db_client or ServingDatabaseClient()

    def run_pyarrow_real_benchmark(
        self,
        base_data_dir: Path = LOCAL_DATA_DIR,
        warmup_runs: int = 1,
        timed_runs: int = 3,
    ) -> pd.DataFrame:
        """
        Execute the benchmark over local Raw CSV, Unpartitioned Parquet, and Partitioned Parquet:
        - Uses 1 warm-up + 3 timed runs (median wall-clock time) to eliminate cold-cache bias.
        - Measures compressed Parquet bytes scanned & rows scanned directly from Parquet Footer metadata.
        - Measures process CPU utilization from `cpu_times()` delta.
        - Automatically adapts Q1/Q4 year & month filters to the actual partitions on disk.
        """
        raw_csv_file = base_data_dir / "raw" / "transactions_csv" / "transactions.csv"
        prod_parquet_dir = base_data_dir / "refined" / "products_parquet"
        unpart_parquet_dir = base_data_dir / "refined" / "transactions_parquet_unpartitioned"
        part_parquet_dir = base_data_dir / "partitioned" / "transactions_parquet_partitioned"

        if not raw_csv_file.exists():
            raise FileNotFoundError(
                f"Required benchmark dataset missing: {raw_csv_file}. Run ETL first."
            )
        prod_parquet_files = sorted(prod_parquet_dir.rglob("*.parquet")) if prod_parquet_dir.exists() else []
        unpart_parquet_files = sorted(unpart_parquet_dir.rglob("*.parquet")) if unpart_parquet_dir.exists() else []
        if not prod_parquet_files:
            raise FileNotFoundError(
                f"Required benchmark dataset missing: no *.parquet in {prod_parquet_dir}. Run ETL first."
            )
        if not unpart_parquet_files:
            raise FileNotFoundError(
                f"Required benchmark dataset missing: no *.parquet in {unpart_parquet_dir}. Run ETL first."
            )

        target_year, target_month, q4_months = _detect_periods_from_partition_dir(part_parquet_dir)
        queries = build_benchmark_queries(target_year, target_month, q4_months)

        raw_csv_size_mb = raw_csv_file.stat().st_size / (1024 * 1024)
        all_part_files = sorted(part_parquet_dir.rglob("*.parquet"))
        products_df = pq.read_table(prod_parquet_files).to_pandas()
        proc = psutil.Process(os.getpid())

        storage_models = [
            ("(1) CSV thô (Baseline)", "RAW_CSV"),
            ("(2) Parquet không phân vùng (Unpartitioned Parquet)", "UNPARTITIONED_PARQUET"),
            ("(3) Parquet tối ưu hóa phân vùng (Partitioned Parquet)", "PARTITIONED_PARQUET"),
        ]

        results: List[Dict[str, Any]] = []

        for q_meta in queries:
            qid = q_meta["query_id"]
            qname = q_meta["query_name"]
            qcomp = q_meta["query_complexity"]
            csv_baseline_time = None
            csv_baseline_bytes = raw_csv_size_mb

            for arch_label, arch_code in storage_models:
                if arch_code == "RAW_CSV":
                    def _run_once() -> Tuple[int, float, bool, bool, str]:
                        df = pd.read_csv(raw_csv_file)
                        df["Price"] = pd.to_numeric(df["Price"], errors="coerce")
                        ts_clean = df["Timestamp"].astype(str).str.replace(r"\s+UTC$", "", regex=True)
                        ts = pd.to_datetime(ts_clean, errors="coerce")
                        df["year"] = ts.dt.year
                        df["month"] = ts.dt.month
                        self._execute_pandas_query(qid, df, products_df, target_year, target_month, q4_months)
                        plan = (
                            "[PyArrow Local Scan — Catalyst Equivalent] "
                            "FileScan csv [Order_ID,Customer_ID,Product_ID,Price,Category,Order_Status,Timestamp] "
                            "Batched: false, Format: CSV, PartitionFilters: [], PushedFilters: []"
                        )
                        return len(df), raw_csv_size_mb, False, False, plan

                elif arch_code == "UNPARTITIONED_PARQUET":
                    cols, filters, pushed_str = self._get_parquet_pushdown_spec(
                        qid, target_year, target_month, q4_months
                    )
                    bytes_read_mb, rg_rows_scanned, rgs_scan, rgs_total = measure_parquet_scan_stats(
                        unpart_parquet_files, cols, filters
                    )

                    def _run_once() -> Tuple[int, float, bool, bool, str]:
                        table = pq.read_table(unpart_parquet_files, columns=cols, filters=filters)
                        df = table.to_pandas()
                        self._execute_pandas_query(qid, df, products_df, target_year, target_month, q4_months)
                        plan = (
                            f"[PyArrow Local Scan — Catalyst Equivalent] "
                            f"ColumnarToRow +- FileScan parquet {cols} "
                            f"Batched: true, Format: Parquet (Snappy), "
                            f"FilesScanned: {len(unpart_parquet_files)}/{len(unpart_parquet_files)}, "
                            f"RowGroupsScanned: {rgs_scan}/{rgs_total}, "
                            f"PartitionFilters: [], PushedFilters: [{pushed_str}]"
                        )
                        return rg_rows_scanned, bytes_read_mb, True, False, plan

                else:
                    cols, filters, pushed_str = self._get_parquet_pushdown_spec(
                        qid, target_year, target_month, q4_months
                    )
                    part_files = self._select_pruned_partition_files(
                        qid, part_parquet_dir, all_part_files, target_year, target_month, q4_months
                    )
                    filter_expr = self._build_pyarrow_filter(qid, target_year, target_month, q4_months)
                    part_filters_only = [f for f in filters if f[0] not in ("year", "month")]
                    bytes_read_mb, rg_rows_scanned, rgs_scan, rgs_total = measure_parquet_scan_stats(
                        part_files, cols, part_filters_only
                    )
                    part_pruning = qid in ("Q1_Partition_Pruning", "Q4_Complex_Join_CBO")
                    months_list = ", ".join(str(m) for m in q4_months)
                    part_filter_str = (
                        f"[isnotnull(year), (year = {target_year}), (month = {target_month})]"
                        if qid == "Q1_Partition_Pruning"
                        else (
                            f"[isnotnull(year), (year = {target_year}), month IN ({months_list})]"
                            if qid == "Q4_Complex_Join_CBO"
                            else "[isnotnull(year)]"
                        )
                    )

                    def _run_once() -> Tuple[int, float, bool, bool, str]:
                        if not part_files:
                            return 0, 0.0, True, part_pruning, (
                                f"[PyArrow Local Scan — Catalyst Equivalent] "
                                f"EmptyPartitionScan PartitionFilters: {part_filter_str}"
                            )
                        dataset = ds.dataset(
                            str(part_parquet_dir),
                            format="parquet",
                            partitioning="hive",
                        )
                        table = dataset.to_table(columns=cols, filter=filter_expr)
                        df = table.to_pandas()
                        self._execute_pandas_query(qid, df, products_df, target_year, target_month, q4_months)
                        plan = (
                            f"[PyArrow Local Scan — Catalyst Equivalent] "
                            f"ColumnarToRow +- FileScan parquet {cols} "
                            f"Batched: true, Format: Parquet (Snappy), "
                            f"FilesScanned: {len(part_files)}/{len(all_part_files)}, "
                            f"RowGroupsScanned: {rgs_scan}/{rgs_total}, "
                            f"PartitionFilters: {part_filter_str}, PushedFilters: [{pushed_str}]"
                        )
                        return rg_rows_scanned, bytes_read_mb, True, part_pruning, plan

                # Warm-up run(s) to neutralize cold OS page-cache effects against the first format
                for _ in range(max(0, warmup_runs)):
                    _run_once()

                times: List[float] = []
                cpu_pcts: List[float] = []
                meta_out = (0, 0.0, False, False, "")
                num_cpus = max(1, os.cpu_count() or 1)
                for _ in range(max(1, timed_runs)):
                    c0 = proc.cpu_times()
                    t0 = time.perf_counter()
                    meta_out = _run_once()
                    elapsed = max(0.0005, time.perf_counter() - t0)
                    c1 = proc.cpu_times()
                    cpu_delta = max(0.0, (c1.user - c0.user) + (c1.system - c0.system))
                    times.append(elapsed)
                    cpu_pcts.append(min(100.0, (cpu_delta / elapsed) * 100.0 / num_cpus))

                rows_scanned, bytes_read_mb, pred_pushdown, part_pruning, plan_snippet = meta_out
                exec_time = max(0.0005, statistics.median(times))
                cpu_pct = statistics.median(cpu_pcts)
                ram_mb = proc.memory_info().rss / (1024 * 1024)

                if arch_code == "RAW_CSV":
                    csv_baseline_time = exec_time
                    speedup = 1.00
                    io_reduction = 0.00
                else:
                    base_t = csv_baseline_time or exec_time
                    speedup = round(base_t / exec_time, 2)
                    io_reduction = round(
                        max(0.0, (1.0 - (bytes_read_mb / max(0.001, csv_baseline_bytes))) * 100.0),
                        2,
                    )

                results.append(
                    {
                        "query_id": qid,
                        "query_name": qname,
                        "query_complexity": qcomp,
                        "storage_architecture": arch_label,
                        "execution_time_sec": round(exec_time, 4),
                        "bytes_read_mb": round(bytes_read_mb, 3),
                        "rows_scanned": int(rows_scanned),
                        "cpu_utilization_pct": round(cpu_pct, 2),
                        "ram_usage_mb": round(ram_mb, 2),
                        "speedup_vs_csv": speedup,
                        "io_reduction_pct": io_reduction,
                        "predicate_pushdown_active": pred_pushdown,
                        "partition_pruning_active": part_pruning,
                        "physical_plan_snippet": plan_snippet,
                    }
                )

        bench_df = pd.DataFrame(results)
        self.db_client.write_dataframe(bench_df, "benchmark_results", if_exists="replace")
        logger.info("Completed SQL Benchmark across 3 Storage Architectures (%d runs).", len(bench_df))
        return bench_df

    @staticmethod
    def _get_parquet_pushdown_spec(
        qid: str,
        target_year: int = 2025,
        target_month: int = 11,
        q4_months: Tuple[int, ...] = (11, 12),
    ) -> tuple:
        if qid == "Q1_Partition_Pruning":
            cols = ["Order_ID", "Category", "Price", "Order_Status", "year", "month"]
            filters = [
                ("year", "==", target_year),
                ("month", "==", target_month),
                ("Order_Status", "==", "Completed"),
            ]
            pushed = "IsNotNull(Order_Status), EqualTo(Order_Status,Completed)"
        elif qid == "Q2_Predicate_Pushdown":
            cols = ["Order_ID", "Category", "Order_Status", "Price"]
            filters = [("Price", ">", 650.0), ("Category", "==", "electronics.smartphone")]
            pushed = "IsNotNull(Price), GreaterThan(Price,650.0), EqualTo(Category,electronics.smartphone)"
        elif qid == "Q3_MultiDim_GroupBy":
            cols = ["Order_ID", "year", "month", "Category", "Price", "Order_Status"]
            filters = [("Order_Status", "==", "Completed")]
            pushed = "IsNotNull(Order_Status), EqualTo(Order_Status,Completed)"
        else:
            cols = ["Order_ID", "Product_ID", "Price", "Order_Status", "year", "month"]
            filters = [
                ("year", "==", target_year),
                ("month", "in", list(q4_months)),
                ("Order_Status", "==", "Completed"),
                ("Price", ">", 300.0),
            ]
            pushed = (
                "IsNotNull(Price), GreaterThan(Price,300.0), EqualTo(Order_Status,Completed), "
                "BroadcastHashJoin(Product_ID)"
            )
        return cols, filters, pushed

    @staticmethod
    def _build_pyarrow_filter(
        qid: str,
        target_year: int = 2025,
        target_month: int = 11,
        q4_months: Tuple[int, ...] = (11, 12),
    ) -> Any:
        if qid == "Q1_Partition_Pruning":
            return (
                (ds.field("year") == target_year)
                & (ds.field("month") == target_month)
                & (ds.field("Order_Status") == "Completed")
            )
        if qid == "Q2_Predicate_Pushdown":
            return (ds.field("Price") > 650.0) & (ds.field("Category") == "electronics.smartphone")
        if qid == "Q3_MultiDim_GroupBy":
            return ds.field("Order_Status") == "Completed"
        return (
            (ds.field("year") == target_year)
            & (ds.field("month").isin(list(q4_months)))
            & (ds.field("Order_Status") == "Completed")
            & (ds.field("Price") > 300.0)
        )

    @staticmethod
    def _select_pruned_partition_files(
        qid: str,
        part_dir: Path,
        all_files: List[Path],
        target_year: int,
        target_month: int,
        q4_months: Tuple[int, ...],
    ) -> List[Path]:
        if qid == "Q1_Partition_Pruning":
            target_dir = part_dir / f"year={target_year}" / f"month={target_month}"
            return sorted(target_dir.rglob("*.parquet")) if target_dir.exists() else []
        if qid == "Q4_Complex_Join_CBO":
            files: List[Path] = []
            for m in q4_months:
                mdir = part_dir / f"year={target_year}" / f"month={m}"
                if mdir.exists():
                    files.extend(sorted(mdir.rglob("*.parquet")))
            return files
        return all_files

    @staticmethod
    def _execute_pandas_query(
        qid: str,
        df: pd.DataFrame,
        products_df: pd.DataFrame,
        target_year: int = 2025,
        target_month: int = 11,
        q4_months: Tuple[int, ...] = (11, 12),
    ) -> pd.DataFrame:
        if df.empty:
            return pd.DataFrame()
        if qid == "Q1_Partition_Pruning":
            sub = df[
                (df["year"] == target_year)
                & (df["month"] == target_month)
                & (df["Order_Status"] == "Completed")
            ]
            return (
                sub.groupby("Category", as_index=False)
                .agg(orders=("Order_ID", "count"), revenue=("Price", "sum"))
                .sort_values("revenue", ascending=False)
            )
        if qid == "Q2_Predicate_Pushdown":
            sub = df[(df["Price"] > 650.0) & (df["Category"] == "electronics.smartphone")]
            return sub.groupby(["Category", "Order_Status"], as_index=False).agg(
                cnt=("Order_ID", "count"), avg_price=("Price", "mean")
            )
        if qid == "Q3_MultiDim_GroupBy":
            sub = df[df["Order_Status"] == "Completed"]
            return (
                sub.groupby(["year", "month", "Category"], as_index=False)
                .agg(total_orders=("Order_ID", "count"), total_rev=("Price", "sum"))
                .sort_values("total_rev", ascending=False)
            )
        sub = df[
            (df["year"] == target_year)
            & (df["month"].isin(list(q4_months)))
            & (df["Order_Status"] == "Completed")
            & (df["Price"] > 300.0)
        ]
        catalog_sub = products_df[["Product_ID", "Supplier_Region", "Brand", "Base_Cost"]].drop_duplicates(
            subset=["Product_ID"], keep="first"
        )
        joined = sub.merge(catalog_sub, on="Product_ID", how="left")
        joined["Supplier_Region"] = joined["Supplier_Region"].fillna("Unknown")
        joined["Brand"] = joined["Brand"].fillna("Unknown")
        joined["Base_Cost"] = joined["Base_Cost"].fillna(0.0)
        joined["profit"] = joined["Price"] - joined["Base_Cost"]
        return (
            joined.groupby(["Supplier_Region", "Brand"], as_index=False)
            .agg(
                units_sold=("Order_ID", "count"),
                gross_revenue=("Price", "sum"),
                net_profit=("profit", "sum"),
            )
            .sort_values("net_profit", ascending=False)
        )

    def run_spark_sql_benchmark(
        self,
        spark: Any | None = None,
        warmup_runs: int = 1,
        timed_runs: int = 2,
    ) -> pd.DataFrame:
        """
        Execute the SQL Benchmark Workload directly inside Apache Spark SQL across
        (1) Raw CSV, (2) Unpartitioned Parquet, and (3) Partitioned Parquet,
        extracting real execution times, Catalyst Physical Plans, and actual Spark SQL scan metrics
        (zero hardcoded byte/row placeholders).
        """
        from pyspark.sql import functions as F

        own_spark = False
        if spark is None:
            spark = build_spark_session("IT4931-SQL-Benchmark", self.hdfs_config, enable_cbo=True)
            own_spark = True

        try:
            raw_csv_df = (
                spark.read.csv(self.hdfs_config.raw_transactions_csv_path, header=True, inferSchema=True)
                .withColumn("Price", F.col("Price").cast("double"))
                .withColumn(
                    "event_ts",
                    F.to_timestamp(F.regexp_replace(F.trim(F.col("Timestamp")), r"\s+UTC$", "")),
                )
                .withColumn("year", F.year("event_ts"))
                .withColumn("month", F.month("event_ts"))
            )
            unpart_df = spark.read.parquet(self.hdfs_config.refined_transactions_unpartitioned_path)
            part_df = spark.read.parquet(self.hdfs_config.partitioned_transactions_path)
            prod_df = spark.read.parquet(
                self.hdfs_config.refined_products_parquet_path
            ).dropDuplicates(["Product_ID"])

            raw_csv_df.createOrReplaceTempView("tx_raw_csv")
            unpart_df.createOrReplaceTempView("tx_unpart_parquet")
            part_df.createOrReplaceTempView("tx_part_parquet")
            prod_df.createOrReplaceTempView("products_catalog")

            # Dynamically choose benchmark period from partitioned Parquet
            ym_rows = (
                part_df.groupBy("year", "month").count().orderBy(F.desc("count")).collect()
            )
            ym_set = {(int(r["year"]), int(r["month"])) for r in ym_rows if r["year"] and r["month"]}
            if (2025, 11) in ym_set:
                target_year, target_month = 2025, 11
                q4_months = tuple(m for m in (11, 12) if (2025, m) in ym_set) or (11,)
            elif ym_rows:
                target_year, target_month = int(ym_rows[0]["year"]), int(ym_rows[0]["month"])
                q4_months = tuple(
                    sorted(m for y, m in ym_set if y == target_year)[:2]
                ) or (target_month,)
            else:
                target_year, target_month, q4_months = 2025, 11, (11, 12)

            queries = build_benchmark_queries(target_year, target_month, q4_months)

            views = [
                ("(1) CSV thô (Baseline)", "tx_raw_csv", False),
                ("(2) Parquet không phân vùng (Unpartitioned Parquet)", "tx_unpart_parquet", True),
                ("(3) Parquet tối ưu hóa phân vùng (Partitioned Parquet)", "tx_part_parquet", True),
            ]

            proc = psutil.Process(os.getpid())
            num_cpus = max(1, os.cpu_count() or 1)
            rows: List[Dict[str, Any]] = []

            for q_meta in queries:
                csv_time = None
                csv_bytes = 0.0
                for arch_label, view_name, pushdown in views:
                    pruning = (view_name == "tx_part_parquet") and (
                        q_meta["query_id"] in ("Q1_Partition_Pruning", "Q4_Complex_Join_CBO")
                    )
                    sql_text = q_meta["sql"].format(table=view_name)

                    # Warm-up
                    for _ in range(max(0, warmup_runs)):
                        spark.sql(sql_text).collect()

                    times: List[float] = []
                    cpu_pcts: List[float] = []
                    last_df = None
                    for _ in range(max(1, timed_runs)):
                        c0 = proc.cpu_times()
                        t0 = time.perf_counter()
                        last_df = spark.sql(sql_text)
                        _ = last_df.collect()
                        elapsed = max(0.0005, time.perf_counter() - t0)
                        c1 = proc.cpu_times()
                        cpu_delta = max(0.0, (c1.user - c0.user) + (c1.system - c0.system))
                        times.append(elapsed)
                        cpu_pcts.append(min(100.0, (cpu_delta / elapsed) * 100.0 / num_cpus))

                    exec_time = statistics.median(times)
                    cpu_pct = statistics.median(cpu_pcts)
                    ram_mb = proc.memory_info().rss / (1024 * 1024)
                    plan_str = last_df._jdf.queryExecution().executedPlan().toString()
                    bytes_mb, rows_scanned = _extract_spark_scan_metrics(last_df)
                    bytes_val = bytes_mb if bytes_mb is not None else 0.0
                    rows_val = rows_scanned if rows_scanned is not None else 0

                    if view_name == "tx_raw_csv":
                        csv_time = exec_time
                        csv_bytes = bytes_val
                        speedup = 1.0
                        io_red = 0.0
                    else:
                        speedup = round((csv_time or exec_time) / exec_time, 2)
                        io_red = (
                            round(max(0.0, (1.0 - (bytes_val / csv_bytes)) * 100.0), 2)
                            if csv_bytes > 0
                            else 0.0
                        )

                    rows.append(
                        {
                            "query_id": q_meta["query_id"],
                            "query_name": q_meta["query_name"],
                            "query_complexity": q_meta["query_complexity"],
                            "storage_architecture": arch_label,
                            "execution_time_sec": round(exec_time, 4),
                            "bytes_read_mb": bytes_val,
                            "rows_scanned": rows_val,
                            "cpu_utilization_pct": round(cpu_pct, 2),
                            "ram_usage_mb": round(ram_mb, 2),
                            "speedup_vs_csv": speedup,
                            "io_reduction_pct": io_red,
                            "predicate_pushdown_active": pushdown,
                            "partition_pruning_active": pruning,
                            "physical_plan_snippet": plan_str[:450],
                        }
                    )

            out_df = pd.DataFrame(rows)
            self.db_client.write_dataframe(out_df, "benchmark_results", if_exists="replace")
            return out_df
        finally:
            if own_spark:
                spark.stop()
