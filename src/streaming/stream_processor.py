"""
Speed Processing Layer - Spark Structured Streaming (Core 3).
Reference:
- Proposal Section III.3:
  - Event-Time Processing over Kafka topic `clickstream-events`
  - Sliding Window: 1 minute duration, sliding every 10 seconds
  - Watermarking: 10 minutes threshold to handle Late Data and prevent State Store memory leaks
  - Real-time metrics: event count, interacting user count, transaction/purchase count per minute
- IT4931 Note 5 (Kafka) & Note 8 (Lambda Architecture):
  - Speed Layer compensates for the processing lag of the Batch Layer
  - Writes incremental Real-Time Views to the PostgreSQL Serving Layer
  - Simultaneously archives clickstream events to HDFS Partitioned Layer (`year=/month=/event_type=/`)
"""

from __future__ import annotations

import logging
import math
import re
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.config import (
    HDFS_CONFIG,
    KAFKA_CONFIG,
    STREAMING_CONFIG,
    HDFSConfig,
    KafkaConfig,
    StreamingConfig,
)
from src.serving.db_client import ServingDatabaseClient

logger = logging.getLogger(__name__)

VALID_EVENT_TYPES = ("view", "cart", "remove_from_cart", "purchase")
MAX_QUARANTINE_SAMPLES = 200


def _parse_duration_to_seconds(duration_str: str, default: int = 600) -> int:
    """Parse Spark interval strings such as '10 minutes', '30 seconds', '1 hour' into seconds."""
    text = str(duration_str or "").strip().lower()
    if not text:
        return default
    try:
        td = pd.Timedelta(text)
        secs = int(td.total_seconds())
        return secs if secs > 0 else default
    except Exception:
        match = re.match(r"^\s*(\d+)\s*(s|sec|second|seconds|m|min|minute|minutes|h|hr|hour|hours)\s*$", text)
        if not match:
            return default
        val = int(match.group(1))
        unit = match.group(2)
        if unit.startswith("h"):
            return val * 3600
        if unit.startswith("m"):
            return val * 60
        return val


class ClickstreamStreamProcessor:
    """
    Spark Structured Streaming processor for real-time e-commerce clickstream analytics
    with Event-Time Sliding Windows (1m window, 10s slide) and Watermarking (10m).
    """

    def __init__(
        self,
        hdfs_config: HDFSConfig = HDFS_CONFIG,
        kafka_config: KafkaConfig = KAFKA_CONFIG,
        streaming_config: StreamingConfig = STREAMING_CONFIG,
        db_client: ServingDatabaseClient | None = None,
    ) -> None:
        self.hdfs_config = hdfs_config
        self.kafka_config = kafka_config
        self.streaming_config = streaming_config
        self.db_client = db_client or ServingDatabaseClient()
        self.last_stream_stats: Dict[str, int] = {}
        self.last_quarantine_df: pd.DataFrame = pd.DataFrame(
            columns=["source_layer", "rejection_reason", "record_key", "raw_payload"]
        )

    def start_spark_structured_streaming(self, spark: Any | None = None) -> None:
        """
        Launch the continuous Spark Structured Streaming query consuming from Kafka
        `clickstream-events`, applying a 10-minute Watermark and 1-minute / 10-second Sliding Window.
        """
        from pyspark.sql import functions as F
        from pyspark.sql.types import (
            BooleanType,
            DoubleType,
            IntegerType,
            StringType,
            StructField,
            StructType,
        )

        if spark is None:
            from src.storage.hdfs_storage_manager import build_spark_session

            spark = build_spark_session("IT4931-Speed-Layer-Streaming", self.hdfs_config)

        event_schema = StructType(
            [
                StructField("event_id", StringType(), True),
                StructField("user_id", StringType(), True),
                StructField("product_id", StringType(), True),
                StructField("event_type", StringType(), True),
                StructField("session_id", StringType(), True),
                StructField("timestamp", StringType(), True),
                StructField("category", StringType(), True),
                StructField("price", DoubleType(), True),
                StructField("is_late", BooleanType(), True),
                StructField("delay_seconds", IntegerType(), True),
            ]
        )

        raw_kafka_stream = (
            spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self.kafka_config.bootstrap_servers)
            .option("subscribe", self.kafka_config.topic)
            .option("startingOffsets", self.streaming_config.starting_offsets)
            .option("maxOffsetsPerTrigger", str(self.streaming_config.max_offsets_per_trigger))
            .option("failOnDataLoss", "false")
            .load()
        )

        decoded_stream = (
            raw_kafka_stream.selectExpr(
                "CAST(key AS STRING) AS kafka_key",
                "CAST(value AS STRING) AS json_payload",
                "timestamp AS kafka_ingest_ts",
            )
            .withColumn("data", F.from_json(F.col("json_payload"), event_schema))
            .withColumn(
                "event_timestamp",
                F.to_timestamp(
                    F.regexp_replace(F.trim(F.col("data.timestamp")), r"\s+UTC$", ""),
                    "yyyy-MM-dd HH:mm:ss",
                ),
            )
        )

        valid_cond = (
            F.col("data").isNotNull()
            & F.col("data.event_id").isNotNull()
            & (F.trim(F.col("data.event_id")) != "")
            & F.col("data.user_id").isNotNull()
            & (F.trim(F.col("data.user_id")) != "")
            & F.col("data.session_id").isNotNull()
            & (F.trim(F.col("data.session_id")) != "")
            & F.col("data.event_type").isNotNull()
            & F.col("data.event_type").isin(list(VALID_EVENT_TYPES))
            & F.col("data.price").isNotNull()
            & (~F.isnan(F.col("data.price")))
            & (F.col("data.price") >= 0.0)
            & F.col("event_timestamp").isNotNull()
            & (
                F.col("event_timestamp")
                <= F.current_timestamp()
                + F.expr(f"INTERVAL {int(self.streaming_config.max_future_skew_minutes)} MINUTES")
            )
        )

        # Dead-Letter / Quarantine stream for malformed JSON, poison pills, or extreme clock skew.
        # Wrap valid_cond in F.coalesce(..., False) to avoid SQL 3-valued NULL silently dropping rows.
        invalid_stream = decoded_stream.filter(~F.coalesce(valid_cond, F.lit(False))).select(
            F.lit("speed_streaming").alias("source_layer"),
            F.when(F.col("data").isNull() | F.col("event_timestamp").isNull(), F.lit("malformed_json_or_timestamp"))
            .when(
                F.col("data.event_type").isNull() | (~F.col("data.event_type").isin(list(VALID_EVENT_TYPES))),
                F.lit("invalid_event_type"),
            )
            .when(
                F.col("data.price").isNull() | F.isnan(F.col("data.price")) | (F.col("data.price") < 0.0),
                F.lit("invalid_price"),
            )
            .otherwise(F.lit("missing_key_or_future_skew"))
            .alias("rejection_reason"),
            F.substring(F.col("kafka_key"), 1, 128).alias("record_key"),
            F.substring(F.col("json_payload"), 1, 1000).alias("raw_payload"),
        )

        # Do NOT chain stateful dropDuplicates before groupBy(window) in Update mode
        # (Spark 3.5 UnsupportedOperationChecker rejects chained stateful ops in Update mode).
        valid_stream = (
            decoded_stream.filter(valid_cond)
            .select("data.*", "event_timestamp")
            .withColumn("year", F.year("event_timestamp"))
            .withColumn("month", F.month("event_timestamp"))
            .withWatermark("event_timestamp", self.streaming_config.watermark_delay)
        )

        watermark_seconds = _parse_duration_to_seconds(self.streaming_config.watermark_delay, default=600)

        # Apply Sliding Window (1 minute duration, 10 seconds slide) with Watermark state eviction
        windowed_metrics = (
            valid_stream.groupBy(
                F.window(
                    F.col("event_timestamp"),
                    self.streaming_config.window_duration,
                    self.streaming_config.slide_duration,
                )
            )
            .agg(
                F.count("event_id").alias("total_events"),
                F.approx_count_distinct("user_id").alias("active_users"),
                F.approx_count_distinct("session_id").alias("active_sessions"),
                F.sum(F.when(F.col("event_type") == "view", 1).otherwise(0)).alias("view_count"),
                F.sum(F.when(F.col("event_type") == "cart", 1).otherwise(0)).alias("cart_count"),
                F.sum(F.when(F.col("event_type") == "remove_from_cart", 1).otherwise(0)).alias(
                    "remove_cart_count"
                ),
                F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"),
                F.round(
                    F.sum(F.when(F.col("event_type") == "purchase", F.col("price")).otherwise(0.0)),
                    2,
                ).alias("gross_sales"),
                F.sum(
                    F.when(
                        F.col("is_late") & (F.col("delay_seconds") <= F.lit(watermark_seconds)),
                        1,
                    ).otherwise(0)
                ).alias("late_events_accepted"),
                # Note: Structured Streaming drops events older than watermark before aggregation,
                # so dropped-late count is tracked externally / in batch replay diagnostics.
                F.lit(0).cast("bigint").alias("late_events_dropped"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "total_events",
                "active_users",
                "active_sessions",
                "view_count",
                "cart_count",
                "remove_cart_count",
                "purchase_count",
                "gross_sales",
                F.when(F.col("view_count") == 0, F.lit(0.0))
                .otherwise(F.round(F.col("purchase_count") * 100.0 / F.col("view_count"), 2))
                .alias("conversion_rate_pct"),
                "late_events_accepted",
                "late_events_dropped",
            )
        )

        category_metrics = (
            valid_stream.filter(F.col("category").isNotNull() & (F.trim(F.col("category")) != ""))
            .groupBy(
                F.window(
                    F.col("event_timestamp"),
                    self.streaming_config.window_duration,
                    self.streaming_config.slide_duration,
                ),
                F.col("category"),
                F.col("event_type"),
            )
            .agg(
                F.count("event_id").alias("event_count"),
                F.round(F.sum("price"), 2).alias("total_value"),
            )
            .select(
                F.col("window.start").alias("window_start"),
                F.col("window.end").alias("window_end"),
                "category",
                "event_type",
                "event_count",
                "total_value",
            )
        )

        # Bounded watermark deduplication on the append-mode HDFS archive sink (Spark 3.5+)
        dedup_hdfs_stream = valid_stream.dropDuplicatesWithinWatermark(["event_id"])

        def write_window_microbatch(batch_df: Any, batch_id: int) -> None:
            pdf = batch_df.toPandas()
            if not pdf.empty:
                self.db_client.upsert_dataframe(
                    pdf,
                    "streaming_window_metrics",
                    conflict_columns=["window_start", "window_end"],
                )
                logger.info("Micro-batch %d: upserted %d sliding windows to Serving Layer.", batch_id, len(pdf))

        def write_category_microbatch(batch_df: Any, batch_id: int) -> None:
            pdf = batch_df.toPandas()
            if not pdf.empty:
                self.db_client.upsert_dataframe(
                    pdf,
                    "streaming_category_metrics",
                    conflict_columns=["window_start", "window_end", "category", "event_type"],
                )
                logger.info("Micro-batch %d: upserted %d category window rows to Serving Layer.", batch_id, len(pdf))

        def write_quarantine_microbatch(batch_df: Any, batch_id: int) -> None:
            pdf = batch_df.toPandas()
            if not pdf.empty:
                self.db_client.write_dataframe(pdf.head(MAX_QUARANTINE_SAMPLES), "quarantine_records", if_exists="append")
                logger.warning("Micro-batch %d: quarantined %d invalid streaming events.", batch_id, len(pdf))

        # 1. Sink to PostgreSQL Serving Layer (window metrics, dedicated checkpoint & idempotent upsert)
        serving_query = (
            windowed_metrics.writeStream.outputMode("update")
            .option("checkpointLocation", f"{self.hdfs_config.streaming_checkpoint_path}_serving")
            .foreachBatch(write_window_microbatch)
            .trigger(processingTime=self.streaming_config.trigger_interval)
            .start()
        )

        # 2. Sink to PostgreSQL Serving Layer (category metrics, dedicated checkpoint & idempotent upsert)
        category_query = (
            category_metrics.writeStream.outputMode("update")
            .option("checkpointLocation", f"{self.hdfs_config.streaming_checkpoint_path}_category")
            .foreachBatch(write_category_microbatch)
            .trigger(processingTime=self.streaming_config.trigger_interval)
            .start()
        )

        # 3. Sink to HDFS Partitioned Layer (year=/month=/event_type=/) with bounded watermark dedup
        hdfs_query = (
            dedup_hdfs_stream.writeStream.format("parquet")
            .outputMode("append")
            .option("path", self.hdfs_config.partitioned_clickstream_path)
            .option("checkpointLocation", f"{self.hdfs_config.streaming_checkpoint_path}_hdfs")
            .option("compression", self.hdfs_config.parquet_compression)
            .partitionBy("year", "month", "event_type")
            .trigger(processingTime="30 seconds")
            .start()
        )

        # 4. Dead-Letter / Quarantine Sink for poison-pill & malformed payloads
        quarantine_query = (
            invalid_stream.writeStream.outputMode("append")
            .option("checkpointLocation", f"{self.hdfs_config.streaming_checkpoint_path}_quarantine")
            .foreachBatch(write_quarantine_microbatch)
            .trigger(processingTime="30 seconds")
            .start()
        )

        queries = [serving_query, category_query, hdfs_query, quarantine_query]
        # Monitor ALL active queries so a failure in HDFS or DLQ sink is never silently masked
        spark.streams.awaitAnyTermination()
        for q in queries:
            exc = q.exception()
            if exc is not None:
                for other in queries:
                    if other.isActive:
                        other.stop()
                raise RuntimeError(f"Streaming query '{q.name or q.id}' failed: {exc}") from exc

    def process_clickstream_events_windowed(
        self,
        events: List[Dict[str, Any]],
        watermark_minutes: int = 10,
        window_seconds: int = 60,
        slide_seconds: int = 10,
        reference_now: Optional[datetime] = None,
        max_future_skew_minutes: Optional[int] = None,
    ) -> Tuple[pd.DataFrame, pd.DataFrame]:
        """
        Execute true Event-Time Sliding Window (1-minute window, 10-second slide)
        and dynamic Watermarking (10-minute threshold) over a clickstream event sequence:
        1. Validates schema & rejects poison pills (bad timestamp, invalid event_type, negative/NaN price, missing IDs).
        2. Rejects extreme future clock-skew timestamps before updating watermark.
        3. Deduplicates events by `event_id` (simulating Kafka retry deduplication).
        4. Tracks dynamic `max_event_ts_seen` in arrival order:
           `watermark = max_event_ts_seen - watermark_minutes`;
           accepts events with `event_ts >= watermark` (inclusive boundary at `600s`),
           drops events with `event_ts < watermark` (`>= 601s`).
        5. Records windows even if they contain ONLY dropped late events; avoids >100% conversion rate when views == 0.
        """
        win_cols = [
            "window_start",
            "window_end",
            "total_events",
            "active_users",
            "active_sessions",
            "view_count",
            "cart_count",
            "remove_cart_count",
            "purchase_count",
            "gross_sales",
            "conversion_rate_pct",
            "late_events_accepted",
            "late_events_dropped",
        ]
        cat_cols = ["window_start", "window_end", "category", "event_type", "event_count", "total_value"]
        q_cols = ["source_layer", "rejection_reason", "record_key", "raw_payload"]

        if not events:
            self.last_stream_stats = {
                "total_raw": 0,
                "poison_pill_dropped": 0,
                "future_skew_dropped": 0,
                "duplicates_dropped": 0,
                "late_accepted": 0,
                "unique_late_dropped": 0,
            }
            self.last_quarantine_df = pd.DataFrame(columns=q_cols)
            return pd.DataFrame(columns=win_cols), pd.DataFrame(columns=cat_cols)

        df = pd.DataFrame(events)
        total_raw = len(df)
        quarantine_rows: List[Dict[str, Any]] = []

        def _quarantine(sub: pd.DataFrame, reason: str) -> None:
            for rec in sub.head(50).to_dict(orient="records"):
                key_val = rec.get("event_id")
                quarantine_rows.append(
                    {
                        "source_layer": "speed_streaming",
                        "rejection_reason": reason,
                        "record_key": None if key_val is None or pd.isna(key_val) else str(key_val)[:128],
                        "raw_payload": str(
                            {k: (None if pd.isna(v) else v) for k, v in rec.items() if k != "event_ts"}
                        )[:1000],
                    }
                )

        # 1. Poison-pill / schema validation
        required_cols = ("event_id", "user_id", "session_id", "timestamp", "event_type", "price")
        if not set(required_cols).issubset(df.columns):
            _quarantine(df, "missing_required_columns")
            self.last_quarantine_df = pd.DataFrame(quarantine_rows[:MAX_QUARANTINE_SAMPLES], columns=q_cols)
            self.last_stream_stats = {
                "total_raw": total_raw,
                "poison_pill_dropped": total_raw,
                "future_skew_dropped": 0,
                "duplicates_dropped": 0,
                "late_accepted": 0,
                "unique_late_dropped": 0,
            }
            return pd.DataFrame(columns=win_cols), pd.DataFrame(columns=cat_cols)

        ts_clean = df["timestamp"].astype(str).str.replace(r"\s+UTC$", "", regex=True).str.strip()
        ts_clean = ts_clean.where(df["timestamp"].notna(), None)
        df["event_ts"] = pd.to_datetime(ts_clean, errors="coerce")
        price_num = pd.to_numeric(df["price"], errors="coerce").replace([np.inf, -np.inf], np.nan)
        df["price"] = price_num

        poison_mask = (
            df["event_ts"].isna()
            | df["event_id"].isna()
            | (df["event_id"].astype(str).str.strip() == "")
            | df["user_id"].isna()
            | (df["user_id"].astype(str).str.strip() == "")
            | df["session_id"].isna()
            | (df["session_id"].astype(str).str.strip() == "")
            | (~df["event_type"].astype(str).isin(VALID_EVENT_TYPES))
            | df["price"].isna()
            | (df["price"] < 0.0)
        )
        poison_count = int(poison_mask.sum())
        if poison_count > 0:
            _quarantine(df.loc[poison_mask], "poison_pill_invalid_event")
        valid_df = df.loc[~poison_mask].copy()

        # 2. Future clock-skew guard (prevents a skewed client clock from jumping watermark)
        skew_min = (
            self.streaming_config.max_future_skew_minutes
            if max_future_skew_minutes is None
            else max_future_skew_minutes
        )
        ref_now = reference_now or datetime.now(timezone.utc).replace(tzinfo=None)
        future_cutoff = pd.Timestamp(ref_now) + timedelta(minutes=skew_min)
        future_mask = valid_df["event_ts"] > future_cutoff
        future_count = int(future_mask.sum())
        if future_count > 0:
            _quarantine(valid_df.loc[future_mask], "future_clock_skew_event")
        valid_df = valid_df.loc[~future_mask].copy()

        # 3. Event-level deduplication by event_id
        dup_mask = valid_df.duplicated(subset=["event_id"], keep="first")
        dup_count = int(dup_mask.sum())
        if dup_count > 0:
            _quarantine(valid_df.loc[dup_mask], "duplicate_event_id")
        dedup_df = valid_df.loc[~dup_mask].copy()

        if dedup_df.empty:
            self.last_quarantine_df = pd.DataFrame(quarantine_rows[:MAX_QUARANTINE_SAMPLES], columns=q_cols)
            self.last_stream_stats = {
                "total_raw": total_raw,
                "poison_pill_dropped": poison_count,
                "future_skew_dropped": future_count,
                "duplicates_dropped": dup_count,
                "late_accepted": 0,
                "unique_late_dropped": 0,
            }
            return pd.DataFrame(columns=win_cols), pd.DataFrame(columns=cat_cols)

        # 4. Dynamic Event-Time Watermark evaluation in arrival order
        watermark_delta = timedelta(minutes=watermark_minutes)
        late_threshold = timedelta(seconds=60)
        max_ts_seen: Optional[pd.Timestamp] = None
        accepted_flags: List[bool] = []
        is_late_flags: List[bool] = []

        for ts_val in dedup_df["event_ts"]:
            if max_ts_seen is None or ts_val > max_ts_seen:
                max_ts_seen = ts_val
            lag = max_ts_seen - ts_val
            watermark_ts = max_ts_seen - watermark_delta
            accepted_flags.append(ts_val >= watermark_ts)
            is_late_flags.append(lag >= late_threshold)

        dedup_df["accepted_by_watermark"] = accepted_flags
        dedup_df["is_late_detected"] = is_late_flags

        accepted_df = dedup_df[dedup_df["accepted_by_watermark"]].copy()
        dropped_df = dedup_df[~dedup_df["accepted_by_watermark"]].copy()
        if not dropped_df.empty:
            _quarantine(dropped_df, "watermark_evicted_late_event")

        self.last_quarantine_df = pd.DataFrame(quarantine_rows[:MAX_QUARANTINE_SAMPLES], columns=q_cols)

        # Event-driven occupied window start generation (O(N * overlap)):
        # Eliminates unbounded dense pd.date_range OOM/hang on epoch-old late events (e.g. 1970-01-01).
        slide_delta = timedelta(seconds=slide_seconds)
        window_delta = timedelta(seconds=window_seconds)
        n_overlap = max(1, math.ceil(window_seconds / slide_seconds))

        base_starts = dedup_df["event_ts"].dt.floor(f"{slide_seconds}s")
        occupied_set = set()
        for k in range(n_overlap):
            offset = k * slide_delta
            candidate_starts = base_starts - offset
            # Exact inclusion condition: w_start <= ts < w_start + window_delta
            valid_candidates = candidate_starts[(candidate_starts + window_delta) > dedup_df["event_ts"]]
            occupied_set.update(valid_candidates.tolist())

        window_starts = sorted(occupied_set)

        # Exclude incomplete trailing tail windows (w_end > max_accepted_ts) when a contiguous
        # complete window exists right before stream end, so the latest window in Serving &
        # v_lambda_unified_sales reflects a real full 60s window instead of a partial tail.
        if not accepted_df.empty and window_starts:
            max_accepted_ts = accepted_df["event_ts"].max()
            latest_full_end = max_accepted_ts.floor(f"{slide_seconds}s")
            latest_full_start = latest_full_end - window_delta
            has_contiguous_full = bool(
                (
                    (accepted_df["event_ts"] >= latest_full_start)
                    & (accepted_df["event_ts"] < latest_full_end)
                ).any()
            )
            if has_contiguous_full:
                window_starts = [ws for ws in window_starts if (ws + window_delta) <= max_accepted_ts]

        # Sort accepted and dropped frames once for O(log N) binary-search window slicing
        accepted_sorted = accepted_df.sort_values("event_ts").reset_index(drop=True)
        dropped_sorted = dropped_df.sort_values("event_ts").reset_index(drop=True)
        acc_ts_arr = accepted_sorted["event_ts"].to_numpy()
        drop_ts_arr = dropped_sorted["event_ts"].to_numpy()

        window_rows: List[Dict[str, Any]] = []
        cat_rows: List[Dict[str, Any]] = []

        for w_start in window_starts:
            w_end = w_start + window_delta
            w_start_np = np.datetime64(w_start)
            w_end_np = np.datetime64(w_end)

            a_lo = int(np.searchsorted(acc_ts_arr, w_start_np, side="left"))
            a_hi = int(np.searchsorted(acc_ts_arr, w_end_np, side="left"))
            win_events = accepted_sorted.iloc[a_lo:a_hi]

            d_lo = int(np.searchsorted(drop_ts_arr, w_start_np, side="left"))
            d_hi = int(np.searchsorted(drop_ts_arr, w_end_np, side="left"))
            dropped_in_win = d_hi - d_lo

            if win_events.empty and dropped_in_win == 0:
                continue

            total_ev = len(win_events)
            active_users = int(win_events["user_id"].nunique()) if total_ev else 0
            active_sessions = int(win_events["session_id"].nunique()) if total_ev else 0
            views = int((win_events["event_type"] == "view").sum()) if total_ev else 0
            carts = int((win_events["event_type"] == "cart").sum()) if total_ev else 0
            rem_carts = int((win_events["event_type"] == "remove_from_cart").sum()) if total_ev else 0
            purchases = int((win_events["event_type"] == "purchase").sum()) if total_ev else 0
            gross_sales = (
                round(float(win_events.loc[win_events["event_type"] == "purchase", "price"].sum()), 2)
                if total_ev
                else 0.0
            )
            # Guard 0 views to avoid misleading >100% conversion rates
            conv_rate = round(purchases * 100.0 / views, 2) if views > 0 else 0.0
            late_accepted = int(win_events["is_late_detected"].sum()) if total_ev else 0

            window_rows.append(
                {
                    "window_start": w_start.strftime("%Y-%m-%d %H:%M:%S"),
                    "window_end": w_end.strftime("%Y-%m-%d %H:%M:%S"),
                    "total_events": total_ev,
                    "active_users": active_users,
                    "active_sessions": active_sessions,
                    "view_count": views,
                    "cart_count": carts,
                    "remove_cart_count": rem_carts,
                    "purchase_count": purchases,
                    "gross_sales": gross_sales,
                    "conversion_rate_pct": conv_rate,
                    "late_events_accepted": late_accepted,
                    "late_events_dropped": dropped_in_win,
                }
            )

            if total_ev > 0 and "category" in win_events.columns:
                cat_grp = win_events.groupby(["category", "event_type"], as_index=False).agg(
                    event_count=("event_id", "count"),
                    total_value=("price", "sum"),
                )
                for _, crow in cat_grp.iterrows():
                    cat_rows.append(
                        {
                            "window_start": w_start.strftime("%Y-%m-%d %H:%M:%S"),
                            "window_end": w_end.strftime("%Y-%m-%d %H:%M:%S"),
                            "category": crow["category"],
                            "event_type": crow["event_type"],
                            "event_count": int(crow["event_count"]),
                            "total_value": round(float(crow["total_value"]), 2),
                        }
                    )

        win_df = pd.DataFrame(window_rows, columns=win_cols)
        cat_df = pd.DataFrame(cat_rows, columns=cat_cols)

        self.last_stream_stats = {
            "total_raw": total_raw,
            "poison_pill_dropped": poison_count,
            "future_skew_dropped": future_count,
            "duplicates_dropped": dup_count,
            "late_accepted": int(accepted_df["is_late_detected"].sum()),
            "unique_late_dropped": len(dropped_df),
        }

        self.db_client.write_dataframe(win_df, "streaming_window_metrics", if_exists="replace")
        self.db_client.write_dataframe(cat_df, "streaming_category_metrics", if_exists="replace")

        logger.info(
            "Processed %d events -> %d windows (Watermark=%dm: %d late accepted, %d unique late dropped, "
            "%d poison pills, %d future skew, %d duplicates).",
            total_raw,
            len(win_df),
            watermark_minutes,
            self.last_stream_stats["late_accepted"],
            self.last_stream_stats["unique_late_dropped"],
            poison_count,
            future_count,
            dup_count,
        )
        return win_df, cat_df

