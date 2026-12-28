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

import hashlib
import sqlite3
import tempfile
import time
import unittest
import warnings
from datetime import datetime, timedelta
from pathlib import Path
from unittest import mock

import numpy as np
import pandas as pd

from src.batch.batch_processor import BatchProcessor
from src.benchmark.sql_benchmark import SQLBenchmarkRunner, _extract_spark_scan_metrics
from src.config import DatabaseConfig
from src.dashboard import ui
from src.ingestion.event_generator import ClickstreamEventGenerator
from src.ingestion.historical_data_loader import (
    convert_kaggle_csv_to_transactions,
    generate_historical_transactions,
    generate_products_catalog,
)
from src.serving.db_client import ServingDatabaseClient
from src.storage.hdfs_storage_manager import HDFSStorageManager, _atomic_replace_directory
from src.streaming.stream_processor import ClickstreamStreamProcessor, _parse_duration_to_seconds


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

    def test_kaggle_converter_handles_nan_ids_whole_floats_and_catalog(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            src_csv = tmp / "kaggle_ids.csv"
            src_csv.write_text(
                "event_time,event_type,product_id,category_id,category_code,brand,price,user_id,user_session\n"
                "2019-10-01 00:01:00 UTC,purchase,1004856,1,electronics.smartphone,samsung,299.99,555,s1\n"
                "2019-10-01 00:02:00 UTC,purchase,,1,electronics.smartphone,apple,999.0,,s2\n"
                "2019-10-01 00:03:00 UTC,cart,1004857,1,,xiaomi,150.0,777,s3\n",
                encoding="utf-8",
            )
            tx_out = tmp / "tx.csv"
            cat_out = tmp / "products_catalog.csv"
            with warnings.catch_warnings(record=True) as caught:
                warnings.simplefilter("always")
                convert_kaggle_csv_to_transactions(
                    src_csv, tx_out, chunksize=10, products_catalog_output_path=cat_out
                )
            # No slow dateutil fallback warnings
            self.assertEqual(len(caught), 0)

            out_df = pd.read_csv(tx_out, dtype={"Customer_ID": str, "Product_ID": str})
            # Whole numeric IDs formatted as ints, never 'CUST_555.0'
            self.assertEqual(out_df.loc[0, "Customer_ID"], "CUST_555")
            self.assertEqual(out_df.loc[0, "Product_ID"], "PROD_1004856")
            # Missing IDs stay NULL, NEVER 'CUST_nan' / 'PROD_nan'
            self.assertTrue(pd.isna(out_df.loc[1, "Customer_ID"]))
            self.assertTrue(pd.isna(out_df.loc[1, "Product_ID"]))
            # Derived products_catalog.csv matches Kaggle products
            self.assertTrue(cat_out.exists())
            cat_df = pd.read_csv(cat_out, dtype={"Product_ID": str})
            self.assertEqual(set(cat_df["Product_ID"]), {"PROD_1004856", "PROD_1004857"})
            self.assertEqual(cat_df.set_index("Product_ID").loc["PROD_1004856", "Brand"], "Samsung")

    def test_synthetic_generator_dup_index_zero_guard(self) -> None:
        prod_df = generate_products_catalog(num_products=5, seed=1)
        # Small batch where dup injection can hit index 0; verify duplicates actually exist
        tx_df, stats = generate_historical_transactions(
            num_records=500, num_customers=50, products_df=prod_df, inject_dirty_rate=0.06, seed=7
        )
        self.assertGreater(stats["duplicate_order_id_injected"], 0)
        self.assertLess(tx_df["Order_ID"].nunique(), len(tx_df))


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

    def test_etl_normalizes_utc_timestamp_and_quarantines_single_bad_clickstream_line(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            prod_df = generate_products_catalog(num_products=2, seed=1)
            raw_tx = pd.DataFrame(
                [
                    {"Order_ID": "O1", "Customer_ID": "C1", "Product_ID": "PROD_00001", "Price": 100.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2025-03-01 10:00:00 UTC"},
                    {"Order_ID": "O2", "Customer_ID": "C2", "Product_ID": "PROD_00001", "Price": 150.0, "Category": "apparel.shoes", "Order_Status": "Completed", "Timestamp": "2025-03-02 10:00:00"},
                ]
            )
            tx_path = tmp / "tx.csv"
            prod_path = tmp / "prod.csv"
            click_path = tmp / "clickstream.json"
            raw_tx.to_csv(tx_path, index=False)
            prod_df.to_csv(prod_path, index=False)
            click_path.write_text(
                '{"event_id":"E1","user_id":"U1","session_id":"S1","event_type":"view","price":10.0,"timestamp":"2025-03-01 10:00:00"}\n'
                '{BROKEN_JSON_LINE\n'
                '{"event_id":"E2","user_id":"U2","session_id":"S2","event_type":"purchase","price":50.0,"timestamp":"2025-03-01 10:01:00"}\n',
                encoding="utf-8",
            )

            mgr = HDFSStorageManager()
            clean_df, _, _ = mgr.transform_raw_to_refined_and_partitioned_pyarrow(
                tx_path, prod_path, raw_click_json_path=click_path, base_data_dir=tmp
            )
            # Persisted Timestamp MUST NOT retain trailing ' UTC'
            self.assertFalse(clean_df["Timestamp"].str.contains("UTC").any())
            # Clickstream Parquet MUST preserve the 2 valid lines and quarantine only the 1 bad line
            click_files = list((tmp / "partitioned" / "clickstream_parquet_partitioned").rglob("*.parquet"))
            self.assertGreaterEqual(len(click_files), 1)
            q_reasons = set(mgr.last_quarantine_df["rejection_reason"])
            self.assertIn("malformed_json_line", q_reasons)

            # Feed clean_df (and also raw mixed UTC/naive) into BatchProcessor -> BOTH customers retained in RFM
            db = _make_temp_db(tmp)
            proc = BatchProcessor(db_client=db)
            views = proc.run_local_batch_analytics(clean_df, prod_df)
            self.assertEqual(int(views["batch_customer_segments"]["customer_count"].sum()), 2)
            views_mixed = proc.run_local_batch_analytics(raw_tx, prod_df)
            self.assertEqual(int(views_mixed["batch_customer_segments"]["customer_count"].sum()), 2)
            db.close()

    def test_row_group_alignment_string_length_and_empty_compression_guard(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            prod_df = generate_products_catalog(num_products=5, seed=1)
            tx_df = pd.DataFrame(
                [
                    {"Order_ID": f"O{i}", "Customer_ID": f"C{i}", "Product_ID": "PROD_00001", "Price": 600.0 + i, "Category": "electronics.smartphone", "Order_Status": "Completed", "Timestamp": "2025-05-01 10:00:00"}
                    for i in range(50)
                ]
            )
            tx_path = tmp / "tx.csv"
            prod_path = tmp / "prod.csv"
            tx_df.to_csv(tx_path, index=False)
            prod_df.to_csv(prod_path, index=False)

            mgr = HDFSStorageManager()
            clean_df, _, _ = mgr.transform_raw_to_refined_and_partitioned_pyarrow(
                tx_path, prod_path, base_data_dir=tmp
            )
            rg_df = mgr.evaluate_row_group_sizes(clean_df, base_data_dir=tmp)
            self.assertTrue((rg_df["hdfs_block_alignment"].str.len() <= 110).all())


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

    def test_epoch_old_late_event_does_not_oom_or_hang(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = _make_temp_db(Path(td))
            proc = ClickstreamStreamProcessor(db_client=db)
            base = datetime(2025, 6, 1, 12, 0, 0)
            events = [
                {"event_id": "E_NOW", "user_id": "U1", "session_id": "S1", "event_type": "view", "category": "apparel.shoes", "price": 50.0, "timestamp": base.strftime("%Y-%m-%d %H:%M:%S")},
                {"event_id": "E_1970", "user_id": "U2", "session_id": "S2", "event_type": "view", "category": "apparel.shoes", "price": 50.0, "timestamp": "1970-01-01 00:00:00"},
            ]
            t0 = time.perf_counter()
            win_df, _ = proc.process_clickstream_events_windowed(
                events, watermark_minutes=10, window_seconds=60, slide_seconds=10, reference_now=base
            )
            elapsed = time.perf_counter() - t0
            self.assertLess(elapsed, 1.0)
            self.assertEqual(proc.last_stream_stats["unique_late_dropped"], 1)
            self.assertTrue((win_df["window_start"].str.startswith("1970-01-01")).any())
            db.close()

    def test_continuous_stream_excludes_partial_tail_so_lambda_view_is_nonzero(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db = _make_temp_db(Path(td))
            gen = ClickstreamEventGenerator(seed=42)
            base = datetime(2025, 6, 1, 12, 0, 0)
            # 1800 events at 100ms step = 180 seconds -> multiple complete 60s windows
            events = gen.generate_batch(count=1800, start_time=base, step_ms=100, inject_edge_cases=True)
            proc = ClickstreamStreamProcessor(db_client=db)
            win_df, _ = proc.process_clickstream_events_windowed(
                events, reference_now=base + timedelta(seconds=200)
            )
            self.assertFalse(win_df.empty)
            latest = win_df.sort_values("window_end").iloc[-1]
            self.assertGreater(int(latest["purchase_count"]), 0)
            self.assertGreater(float(latest["gross_sales"]), 0.0)

            unified = db.read_table("v_lambda_unified_sales")
            speed_row = unified[unified["layer_source"].str.contains("Speed")].iloc[0]
            self.assertGreater(int(speed_row["purchase_count"]), 0)
            self.assertGreater(float(speed_row["total_revenue"]), 0.0)
            db.close()

    def test_parse_duration_to_seconds(self) -> None:
        self.assertEqual(_parse_duration_to_seconds("10 minutes"), 600)
        self.assertEqual(_parse_duration_to_seconds("5 minutes"), 300)
        self.assertEqual(_parse_duration_to_seconds("90 seconds"), 90)
        self.assertEqual(_parse_duration_to_seconds("1 hour"), 3600)
        self.assertEqual(_parse_duration_to_seconds("invalid", default=600), 600)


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
            self.assertIn("[PyArrow Local Scan", q1_part["physical_plan_snippet"].iloc[0])
            db.close()

    def test_upsert_dataframe_handles_pd_timestamp_and_readonly_open_does_not_dirty_db(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "ts_serving.db"
            db = ServingDatabaseClient(config=DatabaseConfig(sqlite_fallback_path=db_path), force_sqlite=True)
            ts_df = pd.DataFrame(
                [
                    {
                        "window_start": pd.Timestamp("2025-06-01 12:00:00"),
                        "window_end": pd.Timestamp("2025-06-01 12:01:00"),
                        "total_events": 12,
                        "active_users": 8,
                        "active_sessions": 9,
                        "view_count": 10,
                        "cart_count": 1,
                        "remove_cart_count": 0,
                        "purchase_count": 1,
                        "gross_sales": 199.99,
                        "conversion_rate_pct": 10.0,
                        "late_events_accepted": 0,
                        "late_events_dropped": 0,
                    }
                ]
            )
            db.upsert_dataframe(ts_df, "streaming_window_metrics", ["window_start", "window_end"])
            db.close()

            before_hash = hashlib.sha256(db_path.read_bytes()).hexdigest()
            # Re-open read-only and read all tables -> file bytes MUST NOT change
            ro_db = ServingDatabaseClient(config=DatabaseConfig(sqlite_fallback_path=db_path), force_sqlite=True)
            stored = ro_db.read_table("streaming_window_metrics")
            ro_db.close()
            after_hash = hashlib.sha256(db_path.read_bytes()).hexdigest()

            self.assertEqual(len(stored), 1)
            self.assertEqual(stored["window_start"].iloc[0], "2025-06-01 12:00:00")
            self.assertEqual(before_hash, after_hash)

    def test_postgres_url_encodes_special_credentials(self) -> None:
        cfg = DatabaseConfig(user="usr@1", password="p:w/d#%", host="db.local", port=5432, database="ecom")
        url = cfg.sqlalchemy_postgres_url
        self.assertIn("usr%401", url)
        self.assertIn("p%3Aw%2Fd%23%25", url)

    def test_raw_csv_benchmark_survives_dirty_price_and_multipart_unpartitioned_parquet(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tmp = Path(td)
            db = _make_temp_db(tmp)
            prod_df = generate_products_catalog(num_products=5, seed=3)
            raw_tx = tmp / "raw" / "transactions_csv" / "transactions.csv"
            raw_prod = tmp / "raw" / "products_csv" / "products_catalog.csv"
            raw_tx.parent.mkdir(parents=True, exist_ok=True)
            raw_prod.parent.mkdir(parents=True, exist_ok=True)
            raw_tx.write_text(
                "Order_ID,Customer_ID,Product_ID,Price,Category,Order_Status,Timestamp\n"
                "ORD_1,CUST_1,PROD_00001,750.0,electronics.smartphone,Completed,2025-11-05 10:00:00\n"
                "ORD_2,CUST_2,PROD_00002,BAD_PRICE,electronics.smartphone,Completed,2025-11-06 10:00:00\n",
                encoding="utf-8",
            )
            prod_df.to_csv(raw_prod, index=False)

            mgr = HDFSStorageManager()
            mgr.transform_raw_to_refined_and_partitioned_pyarrow(raw_tx, raw_prod, base_data_dir=tmp)
            # Simulate Spark multi-part filename in refined/transactions_parquet_unpartitioned
            unpart_dir = tmp / "refined" / "transactions_parquet_unpartitioned"
            (unpart_dir / "part-00000.snappy.parquet").rename(unpart_dir / "part-00000-spark-uuid.snappy.parquet")

            runner = SQLBenchmarkRunner(db_client=db)
            bench_df = runner.run_pyarrow_real_benchmark(base_data_dir=tmp, warmup_runs=0, timed_runs=1)
            self.assertEqual(len(bench_df), 12)
            db.close()

    def test_extract_spark_scan_metrics_unwraps_aqe_and_query_stages(self) -> None:
        class _MetricVal:
            def __init__(self, v: int) -> None:
                self._v = v

            def value(self) -> int:
                return self._v

        class _ScanLeaf:
            def __init__(self, files_size: int, num_rows: int) -> None:
                self._m = {"filesSize": _MetricVal(files_size), "numOutputRows": _MetricVal(num_rows)}

            def children(self):
                return []

            def metrics(self):
                return self._m

        class _QueryStage:
            def __init__(self, inner) -> None:
                self._inner = inner

            def plan(self):
                return self._inner

        class _ProjectNode:
            def __init__(self, children) -> None:
                self._children = children

            def children(self):
                return self._children

            def metrics(self):
                return {"numOutputRows": _MetricVal(999999)}

        class _AdaptivePlan:
            def __init__(self, final_plan) -> None:
                self._final = final_plan

            def finalPhysicalPlan(self):
                return self._final

            def collectLeaves(self):
                raise AssertionError("Should unwrap finalPhysicalPlan, not call broken collectLeaves")

        class _FakeDF:
            def __init__(self, plan) -> None:
                self._jdf = mock.Mock()
                self._jdf.queryExecution.return_value.executedPlan.return_value = plan

        leaf1 = _ScanLeaf(files_size=2 * 1024 * 1024, num_rows=1000)
        leaf2 = _ScanLeaf(files_size=1 * 1024 * 1024, num_rows=500)
        aqe_plan = _AdaptivePlan(_ProjectNode([_QueryStage(leaf1), _QueryStage(leaf2)]))
        mb, rows = _extract_spark_scan_metrics(_FakeDF(aqe_plan))
        self.assertEqual(mb, 3.0)
        self.assertEqual(rows, 1500)

    def test_dashboard_xss_escape_and_ranked_zero_handling(self) -> None:
        payload = "</script><img src=x onerror=alert(1)>"
        doc, _ = ui.table_html(
            [{"label": payload}],
            [[(payload, payload)]],
            page_size=5,
        )
        script_part = doc.split("<script>", 1)[1].split("</script>", 1)[0]
        self.assertNotIn("</script>", script_part.lower())
        self.assertNotIn("<img", script_part.lower())

        # Import ranked() cleanly without triggering Streamlit script execution
        from src.dashboard import app as dash_app

        tied, _ = dash_app.ranked(pd.Series({"Partitioned Parquet": 0.0, "Parquet": 5.0, "CSV": 94.48}))
        self.assertEqual(tied, ["Partitioned Parquet"])

    def test_spark_batch_kmeans_k1_guard_via_mock(self) -> None:
        """Verify Spark MLlib KMeans is NOT invoked when rfm_count == 1 (prevents JVM k=1 crash)."""
        import sys
        import types

        # Build lightweight mock pyspark submodules so this test runs even without pyspark installed
        fake_pyspark = types.ModuleType("pyspark")
        fake_ml = types.ModuleType("pyspark.ml")
        fake_clustering = types.ModuleType("pyspark.ml.clustering")
        fake_feature = types.ModuleType("pyspark.ml.feature")
        fake_sql = types.ModuleType("pyspark.sql")
        fake_F = mock.MagicMock()

        def _forbid_kmeans(*args, **kwargs):
            raise AssertionError("KMeans must not be instantiated when rfm_count == 1!")

        fake_clustering.KMeans = _forbid_kmeans
        fake_feature.StandardScaler = mock.MagicMock()
        fake_feature.VectorAssembler = mock.MagicMock()
        fake_sql.functions = fake_F

        mock_spark = mock.MagicMock()
        tx_df = mock.MagicMock()
        prod_df = mock.MagicMock()
        dedup_prod_df = mock.MagicMock()
        prod_df.dropDuplicates.return_value = dedup_prod_df
        mock_spark.read.parquet.side_effect = [tx_df, prod_df]

        rev_pdf = pd.DataFrame(
            [{"year": 2025, "month": 11, "category": "apparel.shoes", "total_orders": 1, "completed_orders": 1, "cancelled_orders": 0, "total_revenue": 100.0, "avg_order_value": 100.0, "unique_customers": 1}]
        )
        top_pdf = pd.DataFrame(
            [{"product_id": "P1", "product_name": "Shoe", "brand": "Nike", "category": "apparel.shoes", "total_units_sold": 1, "total_revenue": 100.0, "avg_price": 100.0, "profit_margin_pct": 40.0}]
        )
        status_pdf = pd.DataFrame([{"order_status": "Completed", "order_count": 1, "total_value": 100.0}])
        seg_raw_pdf = pd.DataFrame(
            [{"prediction": 0, "customer_count": 1, "avg_recency_days": 0.0, "avg_frequency_orders": 1.0, "avg_monetary_spend": 100.0, "total_seg_revenue": 100.0}]
        )

        sql_res_rev = mock.MagicMock(); sql_res_rev.toPandas.return_value = rev_pdf
        sql_res_top = mock.MagicMock(); sql_res_top.toPandas.return_value = top_pdf
        sql_res_st = mock.MagicMock(); sql_res_st.toPandas.return_value = status_pdf
        sql_res_max = mock.MagicMock(); sql_res_max.collect.return_value = [{"max_ts": datetime(2025, 11, 1, 12, 0, 0)}]
        mock_spark.sql.side_effect = [sql_res_rev, sql_res_top, sql_res_st, sql_res_max]

        rfm_df = mock.MagicMock()
        rfm_df.count.return_value = 1
        rfm_df.withColumn.return_value.groupBy.return_value.agg.return_value.toPandas.return_value = seg_raw_pdf
        tx_df.filter.return_value.withColumn.return_value.filter.return_value.groupBy.return_value.agg.return_value = rfm_df

        with tempfile.TemporaryDirectory() as td:
            db = _make_temp_db(Path(td))
            with mock.patch.dict(
                sys.modules,
                {
                    "pyspark": fake_pyspark,
                    "pyspark.ml": fake_ml,
                    "pyspark.ml.clustering": fake_clustering,
                    "pyspark.ml.feature": fake_feature,
                    "pyspark.sql": fake_sql,
                },
            ):
                proc = BatchProcessor(db_client=db)
                views = proc.run_spark_batch_analytics(spark=mock_spark)
            prod_df.dropDuplicates.assert_called_once_with(["Product_ID"])
            dedup_prod_df.createOrReplaceTempView.assert_called_once_with("products_catalog")
            self.assertEqual(len(views["batch_customer_segments"]), 1)
            self.assertEqual(views["batch_customer_segments"]["segment_name"].iloc[0], "Champions (VIP High-Spend)")
            db.close()


if __name__ == "__main__":
    unittest.main()
