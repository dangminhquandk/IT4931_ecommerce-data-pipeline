"""
Batch Processing Layer - PySpark / Spark SQL & Spark MLlib (Core 2).
Reference:
- Proposal Section III.2:
  - Optimization: Spark Catalyst Optimizer & Cost-Based Optimizer (CBO) for Logical & Physical Query Plans
  - Deep Analytics: Revenue, Order Count, Top 10 Best-Selling Products on >1M historical records
- IT4931 Projects.pptx & Note 8 (Lambda Architecture):
  - Pre-computes Batch Views from the immutable Master Dataset on HDFS/Parquet
  - Applies Machine Learning (Spark MLlib K-Means RFM Customer Segmentation) to discover hidden business insights
  - Persists Batch Views to the PostgreSQL Serving Layer
"""

from __future__ import annotations

import logging
from typing import Any, Dict

import numpy as np
import pandas as pd

from src.config import HDFS_CONFIG, HDFSConfig
from src.serving.db_client import ServingDatabaseClient
from src.storage.hdfs_storage_manager import build_spark_session

logger = logging.getLogger(__name__)


class BatchProcessor:
    """
    Executes Batch Layer aggregations and MLlib customer segmentation over the
    Refined/Partitioned Parquet dataset and writes Batch Views to PostgreSQL.
    """

    def __init__(
        self,
        hdfs_config: HDFSConfig = HDFS_CONFIG,
        db_client: ServingDatabaseClient | None = None,
    ) -> None:
        self.hdfs_config = hdfs_config
        self.db_client = db_client or ServingDatabaseClient()

    def run_spark_batch_analytics(self, spark: Any | None = None) -> Dict[str, pd.DataFrame]:
        """
        Execute Batch Layer analytics using Spark SQL (with Catalyst & CBO) and Spark MLlib K-Means.
        """
        from pyspark.ml.clustering import KMeans
        from pyspark.ml.feature import StandardScaler, VectorAssembler
        from pyspark.sql import functions as F

        own_spark = False
        if spark is None:
            spark = build_spark_session("IT4931-Batch-Layer-Analytics", self.hdfs_config, enable_cbo=True)
            own_spark = True

        try:
            tx_df = spark.read.parquet(self.hdfs_config.partitioned_transactions_path)
            # Deduplicate products_catalog on Product_ID to prevent join fanout
            prod_df = spark.read.parquet(
                self.hdfs_config.refined_products_parquet_path
            ).dropDuplicates(["Product_ID"])

            tx_df.createOrReplaceTempView("transactions")
            prod_df.createOrReplaceTempView("products_catalog")

            # 1. Revenue & Order Volume by Year, Month, Category (Spark SQL)
            rev_sql = """
                SELECT
                    CAST(year AS INT) AS year,
                    CAST(month AS INT) AS month,
                    Category AS category,
                    COUNT(Order_ID) AS total_orders,
                    SUM(CASE WHEN Order_Status = 'Completed' THEN 1 ELSE 0 END) AS completed_orders,
                    SUM(CASE WHEN Order_Status IN ('Cancelled', 'Returned', 'Refunded') THEN 1 ELSE 0 END) AS cancelled_orders,
                    ROUND(SUM(CASE WHEN Order_Status = 'Completed' THEN Price ELSE 0.0 END), 2) AS total_revenue,
                    COALESCE(ROUND(AVG(CASE WHEN Order_Status = 'Completed' THEN Price ELSE NULL END), 2), 0.0) AS avg_order_value,
                    COUNT(DISTINCT Customer_ID) AS unique_customers
                FROM transactions
                GROUP BY year, month, Category
                ORDER BY year, month, total_revenue DESC
            """
            rev_pdf = spark.sql(rev_sql).toPandas()

            # 2. Top 10 Best-Selling Products (LEFT JOIN keeps orphan Product_IDs;
            # revenue-weighted gross margin SUM(Price - Base_Cost) / NULLIF(SUM(Price), 0.0) * 100.0)
            top10_sql = """
                SELECT
                    t.Product_ID AS product_id,
                    COALESCE(p.Product_Name, t.Product_ID) AS product_name,
                    COALESCE(p.Brand, 'Unknown') AS brand,
                    t.Category AS category,
                    COUNT(t.Order_ID) AS total_units_sold,
                    ROUND(SUM(t.Price), 2) AS total_revenue,
                    ROUND(AVG(t.Price), 2) AS avg_price,
                    COALESCE(
                        ROUND(
                            SUM(CASE WHEN p.Base_Cost IS NOT NULL THEN (t.Price - p.Base_Cost) ELSE NULL END)
                            / NULLIF(SUM(CASE WHEN p.Base_Cost IS NOT NULL THEN t.Price ELSE NULL END), 0.0)
                            * 100.0,
                            2
                        ),
                        0.0
                    ) AS profit_margin_pct
                FROM transactions t
                LEFT JOIN products_catalog p ON t.Product_ID = p.Product_ID
                WHERE t.Order_Status = 'Completed'
                GROUP BY t.Product_ID, p.Product_Name, p.Brand, t.Category
                ORDER BY total_revenue DESC, t.Product_ID ASC
                LIMIT 10
            """
            top10_pdf = spark.sql(top10_sql).toPandas()
            top10_pdf.insert(0, "rank_id", range(1, len(top10_pdf) + 1))

            # 3. Order Status Summary
            status_sql = """
                SELECT
                    Order_Status AS order_status,
                    COUNT(Order_ID) AS order_count,
                    ROUND(SUM(Price), 2) AS total_value
                FROM transactions
                GROUP BY Order_Status
                ORDER BY order_count DESC, order_status ASC
            """
            status_pdf = spark.sql(status_sql).toPandas()
            if not status_pdf.empty:
                total_orders_all = max(1, int(status_pdf["order_count"].sum()))
                status_pdf["percentage"] = (status_pdf["order_count"] * 100.0 / total_orders_all).round(2)
            else:
                status_pdf["percentage"] = pd.Series(dtype="float64")
            status_pdf = status_pdf[["order_status", "order_count", "percentage", "total_value"]]

            # 4. Spark MLlib K-Means RFM Customer Segmentation (with empty & k<=1 guards)
            max_date_row = spark.sql(
                "SELECT MAX(TO_TIMESTAMP(REGEXP_REPLACE(TRIM(Timestamp), '\\\\s+UTC$', ''))) AS max_ts "
                "FROM transactions WHERE Order_Status = 'Completed'"
            ).collect()[0]
            ref_ts = max_date_row["max_ts"]

            seg_cols = [
                "segment_id",
                "segment_name",
                "customer_count",
                "avg_recency_days",
                "avg_frequency_orders",
                "avg_monetary_spend",
                "share_of_revenue_pct",
            ]
            if ref_ts is None:
                seg_pdf = pd.DataFrame(columns=seg_cols)
            else:
                rfm_df = (
                    tx_df.filter(F.col("Order_Status") == "Completed")
                    .withColumn(
                        "order_ts",
                        F.to_timestamp(F.regexp_replace(F.trim(F.col("Timestamp")), r"\s+UTC$", "")),
                    )
                    .filter(F.col("order_ts").isNotNull())
                    .groupBy("Customer_ID")
                    .agg(
                        F.datediff(F.lit(ref_ts), F.max("order_ts")).cast("double").alias("recency"),
                        F.count("Order_ID").cast("double").alias("frequency"),
                        F.sum("Price").cast("double").alias("monetary"),
                    )
                )
                rfm_count = rfm_df.count()
                if rfm_count == 0:
                    seg_pdf = pd.DataFrame(columns=seg_cols)
                elif rfm_count == 1:
                    clustered = rfm_df.withColumn("prediction", F.lit(0))
                    seg_pdf = (
                        clustered.groupBy("prediction")
                        .agg(
                            F.count("Customer_ID").alias("customer_count"),
                            F.round(F.avg("recency"), 2).alias("avg_recency_days"),
                            F.round(F.avg("frequency"), 2).alias("avg_frequency_orders"),
                            F.round(F.avg("monetary"), 2).alias("avg_monetary_spend"),
                            F.sum("monetary").alias("total_seg_revenue"),
                        )
                        .toPandas()
                    )
                    seg_pdf = self._label_rfm_segments(seg_pdf)
                else:
                    assembler = VectorAssembler(
                        inputCols=["recency", "frequency", "monetary"],
                        outputCol="raw_features",
                        handleInvalid="skip",
                    )
                    rfm_assembled = assembler.transform(rfm_df)
                    assembled_count = rfm_assembled.count()
                    if assembled_count == 0:
                        seg_pdf = pd.DataFrame(columns=seg_cols)
                    elif assembled_count == 1:
                        clustered = rfm_assembled.withColumn("prediction", F.lit(0))
                        seg_pdf = (
                            clustered.groupBy("prediction")
                            .agg(
                                F.count("Customer_ID").alias("customer_count"),
                                F.round(F.avg("recency"), 2).alias("avg_recency_days"),
                                F.round(F.avg("frequency"), 2).alias("avg_frequency_orders"),
                                F.round(F.avg("monetary"), 2).alias("avg_monetary_spend"),
                                F.sum("monetary").alias("total_seg_revenue"),
                            )
                            .toPandas()
                        )
                        seg_pdf = self._label_rfm_segments(seg_pdf)
                    else:
                        scaler = StandardScaler(
                            inputCol="raw_features",
                            outputCol="features",
                            withStd=True,
                            withMean=True,
                        )
                        scaler_model = scaler.fit(rfm_assembled)
                        rfm_scaled = scaler_model.transform(rfm_assembled)

                        k_clusters = min(4, assembled_count)
                        kmeans = KMeans(
                            featuresCol="features",
                            predictionCol="prediction",
                            k=k_clusters,
                            seed=42,
                            maxIter=20,
                        )
                        km_model = kmeans.fit(rfm_scaled)
                        clustered = km_model.transform(rfm_scaled)

                        seg_pdf = (
                            clustered.groupBy("prediction")
                            .agg(
                                F.count("Customer_ID").alias("customer_count"),
                                F.round(F.avg("recency"), 2).alias("avg_recency_days"),
                                F.round(F.avg("frequency"), 2).alias("avg_frequency_orders"),
                                F.round(F.avg("monetary"), 2).alias("avg_monetary_spend"),
                                F.sum("monetary").alias("total_seg_revenue"),
                            )
                            .toPandas()
                        )
                        seg_pdf = self._label_rfm_segments(seg_pdf)

            views = {
                "batch_revenue_summary": rev_pdf,
                "batch_top_products": top10_pdf,
                "batch_order_status_summary": status_pdf,
                "batch_customer_segments": seg_pdf,
            }
            self.persist_batch_views(views)
            return views
        finally:
            if own_spark:
                spark.stop()

    def run_local_batch_analytics(
        self,
        clean_tx_df: pd.DataFrame,
        products_df: pd.DataFrame,
    ) -> Dict[str, pd.DataFrame]:
        """
        Execute the exact same Batch Views (Revenue Summary, Top 10 Products with LEFT JOIN,
        Order Status Breakdown, and K-Means RFM Customer Segmentation) using Pandas/NumPy
        and persist to the Serving Layer. Handles empty datasets, 0 completed orders,
        orphan Product_IDs, < 4 customers, and zero-variance RFM features gracefully.
        """
        rev_cols = [
            "year",
            "month",
            "category",
            "total_orders",
            "completed_orders",
            "cancelled_orders",
            "total_revenue",
            "avg_order_value",
            "unique_customers",
        ]
        top_cols = [
            "rank_id",
            "product_id",
            "product_name",
            "brand",
            "category",
            "total_units_sold",
            "total_revenue",
            "avg_price",
            "profit_margin_pct",
        ]
        status_cols = ["order_status", "order_count", "percentage", "total_value"]
        seg_cols = [
            "segment_id",
            "segment_name",
            "customer_count",
            "avg_recency_days",
            "avg_frequency_orders",
            "avg_monetary_spend",
            "share_of_revenue_pct",
        ]

        if clean_tx_df.empty:
            logger.warning("Empty transactions dataset received by BatchProcessor; emitting empty Batch Views.")
            views = {
                "batch_revenue_summary": pd.DataFrame(columns=rev_cols),
                "batch_top_products": pd.DataFrame(columns=top_cols),
                "batch_order_status_summary": pd.DataFrame(columns=status_cols),
                "batch_customer_segments": pd.DataFrame(columns=seg_cols),
            }
            self.persist_batch_views(views)
            return views

        logger.info("Computing Batch Views over %d cleaned transactions...", len(clean_tx_df))
        df = clean_tx_df.copy()
        if "year" not in df.columns or "month" not in df.columns:
            ts_str = (
                df["Timestamp"].astype(str).str.replace(r"\s+UTC$", "", regex=True).str.strip()
            )
            ts = pd.to_datetime(ts_str.where(df["Timestamp"].notna(), None), errors="coerce")
            df = df.loc[ts.notna()].copy()
            df["year"] = ts.loc[ts.notna()].dt.year.astype("int32")
            df["month"] = ts.loc[ts.notna()].dt.month.astype("int32")

        df["is_completed"] = (df["Order_Status"] == "Completed").astype(int)
        df["is_cancelled"] = df["Order_Status"].isin(["Cancelled", "Returned", "Refunded"]).astype(int)
        df["completed_price"] = np.where(df["Order_Status"] == "Completed", df["Price"], 0.0)

        # 1. Monthly & Category Revenue Summary
        grouped = df.groupby(["year", "month", "Category"], as_index=False).agg(
            total_orders=("Order_ID", "count"),
            completed_orders=("is_completed", "sum"),
            cancelled_orders=("is_cancelled", "sum"),
            total_revenue=("completed_price", "sum"),
            unique_customers=("Customer_ID", "nunique"),
        )
        grouped["avg_order_value"] = np.where(
            grouped["completed_orders"] > 0,
            np.round(grouped["total_revenue"] / np.maximum(1, grouped["completed_orders"]), 2),
            0.0,
        )
        grouped["total_revenue"] = grouped["total_revenue"].round(2)
        rev_pdf = grouped.rename(columns={"Category": "category"})[rev_cols].sort_values(
            ["year", "month", "total_revenue", "category"],
            ascending=[True, True, False, True],
        )

        # 2. Top 10 Best-Selling Products (LEFT JOIN preserves orphan Product_IDs + tie-breaker)
        completed_df = df[df["Order_Status"] == "Completed"]
        if completed_df.empty:
            top10_pdf = pd.DataFrame(columns=top_cols)
        else:
            prod_agg = (
                completed_df.groupby(["Product_ID", "Category"], as_index=False)
                .agg(
                    total_units_sold=("Order_ID", "count"),
                    total_revenue=("Price", "sum"),
                    avg_price=("Price", "mean"),
                )
                .sort_values(["total_revenue", "Product_ID"], ascending=[False, True])
                .head(10)
            )
            catalog_sub = products_df[["Product_ID", "Product_Name", "Brand", "Base_Cost"]].drop_duplicates(
                subset=["Product_ID"], keep="first"
            )
            top10_merged = prod_agg.merge(catalog_sub, on="Product_ID", how="left")
            top10_merged["Product_Name"] = top10_merged["Product_Name"].fillna(top10_merged["Product_ID"])
            top10_merged["Brand"] = top10_merged["Brand"].fillna("Unknown")

            # Revenue-weighted gross margin: SUM(Price - Base_Cost) / NULLIF(SUM(Price), 0.0) * 100.0
            has_cost = top10_merged["Base_Cost"].notna() & (top10_merged["total_revenue"] > 0)
            gross_profit = top10_merged["total_revenue"] - (
                top10_merged["total_units_sold"] * top10_merged["Base_Cost"]
            )
            margin = np.where(
                has_cost,
                gross_profit
                / np.where(top10_merged["total_revenue"] > 0, top10_merged["total_revenue"], 1.0)
                * 100.0,
                0.0,
            )
            top10_merged["profit_margin_pct"] = np.round(margin, 2)
            top10_merged["total_revenue"] = top10_merged["total_revenue"].round(2)
            top10_merged["avg_price"] = top10_merged["avg_price"].round(2)
            top10_merged.insert(0, "rank_id", range(1, len(top10_merged) + 1))

            top10_pdf = top10_merged.rename(
                columns={
                    "Product_ID": "product_id",
                    "Product_Name": "product_name",
                    "Brand": "brand",
                    "Category": "category",
                }
            )[top_cols]

        # 3. Order Status Distribution
        status_pdf = (
            df.groupby("Order_Status", as_index=False)
            .agg(order_count=("Order_ID", "count"), total_value=("Price", "sum"))
            .rename(columns={"Order_Status": "order_status"})
            .sort_values(["order_count", "order_status"], ascending=[False, True])
        )
        total_cnt = max(1, int(status_pdf["order_count"].sum()))
        status_pdf["percentage"] = (status_pdf["order_count"] * 100.0 / total_cnt).round(2)
        status_pdf["total_value"] = status_pdf["total_value"].round(2)
        status_pdf = status_pdf[status_cols]

        # 4. RFM Customer Segmentation (K-Means with small-N, zero-std & low-RAM distance guards)
        if completed_df.empty:
            seg_pdf = pd.DataFrame(columns=seg_cols)
        else:
            rfm_ts_str = (
                completed_df["Timestamp"]
                .astype(str)
                .str.replace(r"\s+UTC$", "", regex=True)
                .str.strip()
            )
            ts_series = pd.to_datetime(
                rfm_ts_str.where(completed_df["Timestamp"].notna(), None),
                errors="coerce",
            )
            valid_rfm_mask = ts_series.notna()
            completed_valid = completed_df.loc[valid_rfm_mask]
            ts_valid = ts_series.loc[valid_rfm_mask]
            if completed_valid.empty:
                seg_pdf = pd.DataFrame(columns=seg_cols)
            else:
                max_ts = ts_valid.max()
                completed_with_days = completed_valid.assign(
                    days_ago=(max_ts - ts_valid).dt.days.fillna(0).astype(float)
                )
                rfm = completed_with_days.groupby("Customer_ID", as_index=False).agg(
                    recency=("days_ago", "min"),
                    frequency=("Order_ID", "count"),
                    monetary=("Price", "sum"),
                )
                features = rfm[["recency", "frequency", "monetary"]].to_numpy(dtype=np.float64)
                mean = features.mean(axis=0)
                raw_std = features.std(axis=0)
                std = np.where(raw_std == 0, 1.0, raw_std)
                z = (features - mean) / std

                unique_z = np.unique(z, axis=0)
                k_clusters = min(4, len(unique_z))
                if k_clusters <= 1:
                    labels = np.zeros(len(z), dtype=int)
                else:
                    rng = np.random.default_rng(42)
                    init_idx = rng.choice(len(unique_z), size=k_clusters, replace=False)
                    centroids = unique_z[init_idx].copy()
                    z_sq = np.sum(z * z, axis=1)
                    labels = np.zeros(len(z), dtype=int)
                    for _ in range(15):
                        c_sq = np.sum(centroids * centroids, axis=1)
                        # O(N * k) squared distance matrix avoids O(N * k * 3) temp allocation
                        sq_dists = np.maximum(0.0, z_sq[:, None] + c_sq[None, :] - 2.0 * (z @ centroids.T))
                        labels = np.argmin(sq_dists, axis=1)
                        for k in range(k_clusters):
                            mask = labels == k
                            if np.any(mask):
                                centroids[k] = z[mask].mean(axis=0)

                rfm["prediction"] = labels
                seg_raw = rfm.groupby("prediction", as_index=False).agg(
                    customer_count=("Customer_ID", "count"),
                    avg_recency_days=("recency", "mean"),
                    avg_frequency_orders=("frequency", "mean"),
                    avg_monetary_spend=("monetary", "mean"),
                    total_seg_revenue=("monetary", "sum"),
                )
                seg_pdf = self._label_rfm_segments(seg_raw)

        views = {
            "batch_revenue_summary": rev_pdf,
            "batch_top_products": top10_pdf,
            "batch_order_status_summary": status_pdf,
            "batch_customer_segments": seg_pdf,
        }
        self.persist_batch_views(views)
        return views

    @staticmethod
    def _label_rfm_segments(seg_df: pd.DataFrame) -> pd.DataFrame:
        """
        Assign business RFM tier labels safely for any cluster count (0..4+):
        - Empty input -> empty DataFrame with expected schema.
        - 1 cluster -> 'Champions (VIP High-Spend)'.
        - 2+ clusters -> highest recency cluster becomes 'At-Risk / Hibernating Users';
          remaining clusters sorted by avg_monetary_spend descending.
        """
        out_cols = [
            "segment_id",
            "segment_name",
            "customer_count",
            "avg_recency_days",
            "avg_frequency_orders",
            "avg_monetary_spend",
            "share_of_revenue_pct",
        ]
        if seg_df.empty:
            return pd.DataFrame(columns=out_cols)

        df_copy = seg_df.copy().reset_index(drop=True)
        total_rev = max(1.0, float(df_copy["total_seg_revenue"].sum()))

        if len(df_copy) == 1:
            ordered = df_copy.copy()
            tier_names = ["Champions (VIP High-Spend)"]
        else:
            at_risk_idx = int(df_copy["avg_recency_days"].idxmax())
            active_clusters = df_copy.drop(index=at_risk_idx).sort_values(
                ["avg_monetary_spend", "avg_frequency_orders"], ascending=[False, False]
            )
            at_risk_cluster = df_copy.loc[[at_risk_idx]]
            ordered = pd.concat([active_clusters, at_risk_cluster], ignore_index=True)

            active_labels = [
                "Champions (VIP High-Spend)",
                "Loyal Customers (Frequent)",
                "Potential / Promising Buyers",
            ]
            n_active = len(active_clusters)
            tier_names = [
                active_labels[i] if i < len(active_labels) else f"Active Segment {i + 1}"
                for i in range(n_active)
            ] + ["At-Risk / Hibernating Users"]

        ordered["segment_id"] = range(1, len(ordered) + 1)
        ordered["segment_name"] = tier_names[: len(ordered)]
        ordered["avg_recency_days"] = ordered["avg_recency_days"].round(2)
        ordered["avg_frequency_orders"] = ordered["avg_frequency_orders"].round(2)
        ordered["avg_monetary_spend"] = ordered["avg_monetary_spend"].round(2)
        ordered["share_of_revenue_pct"] = (
            ordered["total_seg_revenue"] * 100.0 / total_rev
        ).round(2)
        return ordered[out_cols]

    def persist_batch_views(self, views: Dict[str, pd.DataFrame]) -> None:
        """Persist all computed Batch Views to the PostgreSQL / SQLite Serving Layer."""
        for table_name, df in views.items():
            self.db_client.write_dataframe(df, table_name, if_exists="replace")
            logger.info("Persisted Batch View '%s' (%d rows) to Serving Layer.", table_name, len(df))

