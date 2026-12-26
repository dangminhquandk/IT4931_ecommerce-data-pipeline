"""
Comprehensive Exception, Boundary & Edge-Case Test Suite (IT4931 - Group 3).
Compatible with both `python -m unittest` and `pytest`.
Covers all 6 categories:
1. Ingestion / Kaggle CSV conversion (views excluded, UTC/invalid timestamps, chunking, mkdir)
2. Storage / Veracity ETL (NaT, out-of-range dates, price 0/neg/NaN/Inf/outlier, catalog imputation,
   orphan FK, deterministic Order_ID dedup, atomic directory swap rollback, empty/small row-group eval)
3. Batch Analytics / MLlib RFM (empty dataset, 0 completed orders, N<4 customers, zero-variance features,
   orphan Product_ID LEFT JOIN, Top-10 deterministic tie-breaking)
4. Speed Streaming / Dynamic Watermark (empty stream, 100% too-late events, exact 600s vs 601s boundary,
   future clock-skew rejection, duplicate event_id dedup, poison pills, 0-view conversion rate,
   window containing only dropped late events)
5. Serving DB (PK & index preservation on replace, idempotent upsert, Lambda unified view, SQL identifier guard)
6. SQL Benchmark (dynamic non-2025 dataset periods, real Parquet metadata scan bytes Q1)
"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd

from src.batch.batch_processor import BatchProcessor
from src.benchmark.sql_benchmark import SQLBenchmarkRunner
from src.config import DatabaseConfig
from src.ingestion.event_generator import ClickstreamEventGenerator
from src.ingestion.historical_data_loader import (
    convert_kaggle_csv_to_transactions,
    generate_products_catalog,
)
from src.serving.db_client import ServingDatabaseClient
from src.storage.hdfs_storage_manager import HDFSStorageManager, _atomic_replace_directory
from src.streaming.stream_processor import ClickstreamStreamProcessor


def _make_temp_db(tmp_dir: Path) -> ServingDatabaseClient:
    cfg = DatabaseConfig(sqlite_fallback_path=tmp_dir / "test_serving.db")
    return ServingDatabaseClient(config=cfg, force_sqlite=True)


class TestIngestionEdgeCases(unittest.TestCase):
    def test_kaggle_converter_excludes_views_preserves_nulls_and_creates_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            src_csv = tmp / "kaggle.csv"
            src_csv.write_text(
                "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n"
                "2019-10-01 00:00:00 UTC,view,101,1,electronics.smartphone,apple,999.0,1,s1\n"
                "2019-10-01 00:01:00 UTC,purchase,101,1,,apple,999.0,1,s1\n"
                "BAD_TIMESTAMP,cart,102,1,apparel.shoes,nike,120.5,2,s2\n"
                "2019-10-01 00:02:00 UTC,remove_from_cart,103,1,,sony,bad_price,3,s3\n"
                "2019-10-01 00:03:00 UTC,weird_event,104,1,apparel.shoes,puma,50.0,4,s4\n",
                encoding="utf-8",
            )
            nested_out = tmp / "nested" / "dir" / "out.csv"
            convert_kaggle_csv_to_transactions(src_csv, nested_out, chunksize=2)
            self.assertTrue(nested_out.exists())

            out_df = pd.read_csv(nested_out)
            # View row must be excluded by default (never mapped to Completed revenue)
            self.assertEqual(len(out_df), 4)
            self.assertEqual(list(out_df["Order_Status"]), ["Completed", "Processing", "Cancelled", "Unknown"])
            # Missing category stays NULL (never silently set to accessories.bag / smartphone)
            self.assertTrue(pd.isna(out_df.loc[0, "Category"]))
            # Invalid timestamp stays NULL (never fabricated as 2025-10-15 12:00:00)
            self.assertTrue(pd.isna(out_df.loc[1, "Timestamp"]))
            # Bad price stays NaN (never silently set to 0.0)
            self.assertTrue(pd.isna(out_df.loc[2, "Price"]))

    def test_kaggle_converter_respects_max_rows_and_existing_schema_dir(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            src_csv = tmp / "ready.csv"
            src_csv.write_text(
                "Order_ID,Customer_ID,Product_ID,Price,Category,Order_Status,Timestamp\n"
                "ORD_1,CUST_1,PROD_1,10.0,apparel.shoes,Completed,2025-05-01 10:00:00\n"
                "ORD_2,CUST_2,PROD_2,20.0,apparel.shoes,Completed,2025-05-02 10:00:00\n"
                "ORD_3,CUST_3,PROD_3,30.0,apparel.shoes,Completed,2025-05-03 10:00:00\n",
                encoding="utf-8",
            )
            out_csv = tmp / "deep" / "ready_out.csv"
            convert_kaggle_csv_to_transactions(src_csv, out_csv, max_rows=2, chunksize=1)
            df = pd.read_csv(out_csv)
            self.assertEqual(len(df), 2)


class TestStorageAndVeracityEdgeCases(unittest.TestCase):
    def test_veracity_filters_all_anomalies_and_deduplicates_deterministically(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            prod_df = pd.DataFrame(
                [
                    {
                        "Product_ID": "PROD_00001",
                        "Product_Name": "Shoe 1",
                        "Brand": "Nike",
                        "Category": "apparel.shoes",
                        "List_Price": 100.0,
                        "Base_Cost": 60.0,
                        "Supplier_Region": "Europe",
                    }
                ]
            )
            raw_tx = pd.DataFrame(
                [
                    # Valid, missing Category -> MUST impute from catalog ('apparel.shoes', NOT smartphone)
                    {"Order_ID": "O1", "Customer_ID": "C1", "Product_ID": "PROD_00001", "Price": 100.0, "Category": None, "Order_Status": "Completed", "Timestamp": "2025-03-01 10:00:00 UTC"},
                    # Orphan Product_ID with missing Category -> 'uncategorized'
                    {"Order_ID": "O2", "Customer_ID": "C2", "Product_ID": "PROD_ORPHAN", "Price": 50.0, "Category": "  ", "Order_Status": "Completed", "Timestamp": "2025-03-02 10:00:00"},
                    # Duplicate Order_ID O3: Refunded MUST beat Completed regardless of row order
                    {"Order_ID": "O3", "Customer_ID": "C3", "Product_ID": "PROD_00001", "Price": 200.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2025-03-03 10:00:00"},
                    {"Order_ID": "O3", "Customer_ID": "C3", "Product_ID": "PROD_00001", "Price": 200.0, "Category": "apparel.shoes", "Order_Status": "Refunded", "Timestamp": "2025-03-03 12:00:00"},
                    # Invalid rows that must be rejected without crashing PyArrow
                    {"Order_ID": None, "Customer_ID": "C4", "Product_ID": "PROD_00001", "Price": 10.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2025-03-04 10:00:00"},
                    {"Order_ID": "O5", "Customer_ID": "C5", "Product_ID": "PROD_00001", "Price": 10.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "BAD_TS"},
                    {"Order_ID": "O6", "Customer_ID": "C6", "Product_ID": "PROD_00001", "Price": 10.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2099-01-01 00:00:00"},
                    {"Order_ID": "O7", "Customer_ID": "C7", "Product_ID": "PROD_00001", "Price": 0.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2025-03-05 10:00:00"},
                    {"Order_ID": "O8", "Customer_ID": "C8", "Product_ID": "PROD_00001", "Price": np.inf, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2025-03-05 10:00:00"},
                    {"Order_ID": "O9", "Customer_ID": "C9", "Product_ID": "PROD_00001", "Price": 9999999.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2025-03-05 10:00:00"},
                    {"Order_ID": "O10", "Customer_ID": "C10", "Product_ID": "PROD_00001", "Price": 10.0, "Category": "apparel.shoes", "Order_Status": "WeirdStatus", "Timestamp": "2025-03-05 10:00:00"},
                ]
            )
            tx_path = tmp / "tx.csv"
            prod_path = tmp / "prod.csv"
            raw_tx.to_csv(tx_path, index=False)
            prod_df.to_csv(prod_path, index=False)

            mgr = HDFSStorageManager()
            clean_df, quality_df, storage_df = mgr.transform_raw_to_refined_and_partitioned_pyarrow(
                tx_path, prod_path, base_data_dir=tmp
            )

            self.assertEqual(len(clean_df), 3)
            self.assertEqual(set(clean_df["Order_ID"]), {"O1", "O2", "O3"})
            by_id = clean_df.set_index("Order_ID")
            self.assertEqual(by_id.loc["O1", "Category"], "apparel.shoes")
            self.assertEqual(by_id.loc["O2", "Category"], "uncategorized")
            self.assertEqual(by_id.loc["O3", "Order_Status"], "Refunded")
            # Waterfall final retained count matches clean_df length
            self.assertEqual(int(quality_df["clean_records_retained"].iloc[-1]), 3)
            self.assertFalse(mgr.last_quarantine_df.empty)
            self.assertEqual(len(storage_df), 3)

    def test_empty_raw_and_row_group_eval(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            prod_df = generate_products_catalog(num_products=5, seed=1)
            empty_tx = pd.DataFrame(
                columns=["Order_ID", "Customer_ID", "Product_ID", "Price", "Category", "Order_Status", "Timestamp"]
            )
            tx_path = tmp / "empty.csv"
            prod_path = tmp / "prod.csv"
            empty_tx.to_csv(tx_path, index=False)
            prod_df.to_csv(prod_path, index=False)

            mgr = HDFSStorageManager()
            clean_df, _, _ = mgr.transform_raw_to_refined_and_partitioned_pyarrow(
                tx_path, prod_path, base_data_dir=tmp
            )
            self.assertTrue(clean_df.empty)
            rg_df = mgr.evaluate_row_group_sizes(clean_df, base_data_dir=tmp)
            self.assertTrue(rg_df.empty)

    def test_atomic_replace_directory_rolls_back_on_failure(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            target = tmp / "part"
            target.mkdir()
            (target / "keep.parquet").write_text("ok", encoding="utf-8")
            staging = tmp / "staging"
            staging.mkdir()
            (staging / "new.parquet").write_text("new", encoding="utf-8")

            real_rename = Path.rename

            def failing_rename(self_path: Path, dst: Path) -> Path:
                if self_path == staging:
                    raise OSError("Simulated mid-swap failure")
                return real_rename(self_path, dst)

            with mock.patch.object(Path, "rename", failing_rename):
                with self.assertRaises(OSError):
                    _atomic_replace_directory(staging, target)

            # Original directory & file must remain intact!
            self.assertTrue((target / "keep.parquet").exists())
            self.assertEqual((target / "keep.parquet").read_text(encoding="utf-8"), "ok")


class TestBatchLayerEdgeCases(unittest.TestCase):
    def test_empty_and_zero_completed_orders(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = _make_temp_db(Path(td))
            prod_df = generate_products_catalog(num_products=5, seed=1)
            proc = BatchProcessor(db_client=db)

            # Empty DataFrame
            views_empty = proc.run_local_batch_analytics(pd.DataFrame(), prod_df)
            for v in views_empty.values():
                self.assertTrue(v.empty)

            # Only cancelled orders (0 Completed)
            cancelled_only = pd.DataFrame(
                [
                    {
                        "Order_ID": "O1",
                        "Customer_ID": "C1",
                        "Product_ID": "PROD_00001",
                        "Price": 100.0,
                        "Category": "apparel.shoes",
                        "Order_Status": "Cancelled",
                        "Timestamp": "2025-02-01 10:00:00",
                        "year": 2025,
                        "month": 2,
                    }
                ]
            )
            views_cancel = proc.run_local_batch_analytics(cancelled_only, prod_df)
            self.assertTrue(views_cancel["batch_top_products"].empty)
            self.assertTrue(views_cancel["batch_customer_segments"].empty)
            self.assertEqual(float(views_cancel["batch_revenue_summary"]["avg_order_value"].iloc[0]), 0.0)

    def test_small_customer_count_identical_rfm_and_orphan_left_join(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = _make_temp_db(Path(td))
            prod_df = generate_products_catalog(num_products=2, seed=1)
            # 2 customers with identical RFM features + 1 orphan Product_ID tied on revenue
            tx_df = pd.DataFrame(
                [
                    {"Order_ID": "O1", "Customer_ID": "C1", "Product_ID": "PROD_ORPHAN_B", "Price": 100.0, "Category": "uncategorized", "Order_Status": "Completed", "Timestamp": "2025-05-01 10:00:00", "year": 2025, "month": 5},
                    {"Order_ID": "O2", "Customer_ID": "C2", "Product_ID": "PROD_ORPHAN_A", "Price": 100.0, "Category": "uncategorized", "Order_Status": "Completed", "Timestamp": "2025-05-01 10:00:00", "year": 2025, "month": 5},
                ]
            )
            proc = BatchProcessor(db_client=db)
            views = proc.run_local_batch_analytics(tx_df, prod_df)
            top = views["batch_top_products"]
            # LEFT JOIN keeps orphan Product_IDs; tie-breaker orders A before B
            self.assertEqual(list(top["product_id"]), ["PROD_ORPHAN_A", "PROD_ORPHAN_B"])
            self.assertEqual(top["brand"].iloc[0], "Unknown")
            self.assertEqual(float(top["profit_margin_pct"].iloc[0]), 0.0)
            # Identical RFM rows collapse safely to 1 segment
            self.assertEqual(len(views["batch_customer_segments"]), 1)
            self.assertEqual(views["batch_customer_segments"]["segment_name"].iloc[0], "Champions (VIP High-Spend)")


class TestStreamingWatermarkEdgeCases(unittest.TestCase):
    def test_empty_stream_and_all_poison_pills(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = _make_temp_db(Path(td))
            proc = ClickstreamStreamProcessor(db_client=db)

            win, cat = proc.process_clickstream_events_windowed([])
            self.assertTrue(win.empty)
            self.assertTrue(cat.empty)

            poison = [
                {"event_id": "E1", "user_id": "U1", "session_id": "S1", "event_type": "bad_type", "price": 10.0, "timestamp": "2025-01-01 00:00:00"},
                {"event_id": "E2", "user_id": "U1", "session_id": "S1", "event_type": "view", "price": -5.0, "timestamp": "2025-01-01 00:00:00"},
                {"event_id": "E3", "user_id": "U1", "session_id": "S1", "event_type": "view", "price": 10.0, "timestamp": "NOT_A_TS"},
            ]
            win2, cat2 = proc.process_clickstream_events_windowed(poison)
            self.assertTrue(win2.empty)
            self.assertEqual(proc.last_stream_stats["poison_pill_dropped"], 3)
            self.assertEqual(len(proc.last_quarantine_df), 3)

    def test_dynamic_watermark_exact_boundary_dedup_future_skew_and_zero_views(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = _make_temp_db(Path(td))
            proc = ClickstreamStreamProcessor(db_client=db)

            base = datetime(2025, 6, 1, 12, 0, 0)
            events = [
                # Anchor event establishes max_event_ts = 12:00:00 -> watermark = 11:50:00
                {"event_id": "E_ANCHOR", "user_id": "U1", "session_id": "S1", "event_type": "purchase", "category": "electronics.smartphone", "price": 500.0, "timestamp": base.strftime("%Y-%m-%d %H:%M:%S")},
                # Duplicate of anchor (must be deduplicated)
                {"event_id": "E_ANCHOR", "user_id": "U1", "session_id": "S1", "event_type": "purchase", "category": "electronics.smartphone", "price": 500.0, "timestamp": base.strftime("%Y-%m-%d %H:%M:%S")},
                # Future clock skew (+2 hours) must be rejected BEFORE moving watermark
                {"event_id": "E_FUTURE", "user_id": "U9", "session_id": "S9", "event_type": "view", "category": "electronics.smartphone", "price": 100.0, "timestamp": (base + timedelta(hours=2)).strftime("%Y-%m-%d %H:%M:%S")},
                # Exact watermark boundary (600s late = 11:50:00) -> MUST be accepted
                {"event_id": "E_EXACT_600", "user_id": "U2", "session_id": "S2", "event_type": "view", "category": "electronics.smartphone", "price": 100.0, "timestamp": (base - timedelta(seconds=600)).strftime("%Y-%m-%d %H:%M:%S")},
                # Just over watermark boundary (601s late = 11:49:59) -> MUST be dropped
                {"event_id": "E_LATE_601", "user_id": "U3", "session_id": "S3", "event_type": "view", "category": "electronics.smartphone", "price": 100.0, "timestamp": (base - timedelta(seconds=601)).strftime("%Y-%m-%d %H:%M:%S")},
                # Even earlier dropped event (only dropped event in its window) -> window MUST still be recorded
                {"event_id": "E_LATE_20M", "user_id": "U4", "session_id": "S4", "event_type": "view", "category": "electronics.smartphone", "price": 100.0, "timestamp": (base - timedelta(minutes=20)).strftime("%Y-%m-%d %H:%M:%S")},
            ]

            win_df, _ = proc.process_clickstream_events_windowed(
                events, watermark_minutes=10, window_seconds=60, slide_seconds=10, reference_now=base
            )
            stats = proc.last_stream_stats
            self.assertEqual(stats["duplicates_dropped"], 1)
            self.assertEqual(stats["future_skew_dropped"], 1)
            self.assertEqual(stats["unique_late_dropped"], 2)

            # Purchase window at 12:00:00 has 0 views -> conversion_rate_pct MUST be 0.0 (not 100%)
            purchase_win = win_df[win_df["purchase_count"] > 0]
            self.assertTrue((purchase_win["conversion_rate_pct"] == 0.0).all())
            self.assertTrue((purchase_win["purchase_count"] == 1).all())

            # Window containing ONLY E_LATE_20M (11:40:00) must appear with total_events == 0 & late_events_dropped == 1
            dropped_only = win_df[(win_df["total_events"] == 0) & (win_df["late_events_dropped"] > 0)]
            self.assertFalse(dropped_only.empty)


class TestServingDBAndBenchmarkEdgeCases(unittest.TestCase):
    def test_replace_preserves_pk_indexes_and_upsert_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "serving.db"
            db = ServingDatabaseClient(config=DatabaseConfig(sqlite_fallback_path=db_path), force_sqlite=True)

            rev_df = pd.DataFrame(
                [
                    {
                        "year": 2025,
                        "month": 11,
                        "category": "electronics.smartphone",
                        "total_orders": 10,
                        "completed_orders": 8,
                        "cancelled_orders": 2,
                        "total_revenue": 1000.0,
                        "avg_order_value": 125.0,
                        "unique_customers": 6,
                    }
                ]
            )
            db.write_dataframe(rev_df, "batch_revenue_summary", if_exists="replace")

            with sqlite3.connect(db_path) as conn:
                idx_names = {
                    r[0]
                    for r in conn.execute(
                        "SELECT name FROM sqlite_master WHERE type='index' AND sql IS NOT NULL"
                    ).fetchall()
                }
            self.assertIn("idx_batch_rev_ym", idx_names)
            self.assertIn("idx_batch_rev_cat", idx_names)

            # Upsert same window twice with updated total_events -> single row with latest count
            w1 = pd.DataFrame(
                [
                    {
                        "window_start": "2025-06-01 12:00:00",
                        "window_end": "2025-06-01 12:01:00",
                        "total_events": 5,
                        "active_users": 3,
                        "active_sessions": 3,
                        "view_count": 4,
                        "cart_count": 0,
                        "remove_cart_count": 0,
                        "purchase_count": 1,
                        "gross_sales": 200.0,
                        "conversion_rate_pct": 25.0,
                        "late_events_accepted": 0,
                        "late_events_dropped": 0,
                    }
                ]
            )
            db.upsert_dataframe(w1, "streaming_window_metrics", ["window_start", "window_end"])
            w2 = w1.copy()
            w2["total_events"] = 9
            w2["gross_sales"] = 450.0
            db.upsert_dataframe(w2, "streaming_window_metrics", ["window_start", "window_end"])

            stored = db.read_table("streaming_window_metrics")
            self.assertEqual(len(stored), 1)
            self.assertEqual(int(stored["total_events"].iloc[0]), 9)
            self.assertEqual(float(stored["gross_sales"].iloc[0]), 450.0)

            unified = db.read_table("v_lambda_unified_sales")
            self.assertEqual(len(unified), 2)

            with self.assertRaises(ValueError):
                db.read_table("batch_revenue_summary; DROP TABLE batch_revenue_summary")

    def test_benchmark_adapts_to_non_2025_dataset(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            db = _make_temp_db(tmp)
            prod_df = generate_products_catalog(num_products=10, seed=7)
            rows = []
            for i in range(40):
                month = 10 if i < 25 else 9
                rows.append(
                    {
                        "Order_ID": f"ORD_{i:04d}",
                        "Customer_ID": f"CUST_{i % 10}",
                        "Product_ID": f"PROD_{(i % 10) + 1:05d}",
                        "Price": 700.0 if i % 2 == 0 else 200.0,
                        "Category": "electronics.smartphone",
                        "Order_Status": "Completed",
                        "Timestamp": f"2019-{month:02d}-{(i % 20) + 1:02d} 10:00:00",
                    }
                )
            raw_tx = tmp / "raw" / "transactions_csv" / "transactions.csv"
            raw_prod = tmp / "raw" / "products_csv" / "products_catalog.csv"
            raw_tx.parent.mkdir(parents=True, exist_ok=True)
            raw_prod.parent.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(rows).to_csv(raw_tx, index=False)
            prod_df.to_csv(raw_prod, index=False)

            mgr = HDFSStorageManager()
            mgr.transform_raw_to_refined_and_partitioned_pyarrow(raw_tx, raw_prod, base_data_dir=tmp)

            runner = SQLBenchmarkRunner(db_client=db)
            bench_df = runner.run_pyarrow_real_benchmark(base_data_dir=tmp, warmup_runs=0, timed_runs=1)
            q1_part = bench_df[
                (bench_df["query_id"] == "Q1_Partition_Pruning")
                & (bench_df["storage_architecture"].str.contains("Partitioned"))
            ]
            # Must dynamically target 2019-10 and find real rows!
            self.assertGreater(int(q1_part["rows_scanned"].iloc[0]), 0)
            self.assertIn("year = 2019", q1_part["physical_plan_snippet"].iloc[0])


if __name__ == "__main__":
    unittest.main()
