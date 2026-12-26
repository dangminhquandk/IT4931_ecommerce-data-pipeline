"""Entrypoint for submitting Spark Batch ETL, Analytics & SQL Benchmark via spark-submit."""

from __future__ import annotations

import logging

from src.batch.batch_processor import BatchProcessor
from src.benchmark.sql_benchmark import SQLBenchmarkRunner
from src.config import HDFS_CONFIG
from src.serving.db_client import ServingDatabaseClient
from src.storage.hdfs_storage_manager import HDFSStorageManager, build_spark_session


def run_spark_batch_pipeline() -> None:
    db_client = ServingDatabaseClient()
    spark = build_spark_session("IT4931-Spark-Batch-Pipeline", HDFS_CONFIG, enable_cbo=True)
    try:
        logging.info("[1/3] Running Spark Raw -> Refined -> Partitioned ETL on HDFS...")
        storage_mgr = HDFSStorageManager(HDFS_CONFIG)
        quality_df = storage_mgr.transform_raw_to_refined_and_partitioned_spark(spark)
        db_client.write_dataframe(quality_df, "data_quality_report", if_exists="replace")

        logging.info("[2/3] Running Spark SQL Batch Analytics & MLlib RFM K-Means...")
        batch_proc = BatchProcessor(hdfs_config=HDFS_CONFIG, db_client=db_client)
        batch_proc.run_spark_batch_analytics(spark)

        logging.info("[3/3] Running Spark SQL Benchmark with Catalyst execution plan metrics...")
        bench_runner = SQLBenchmarkRunner(hdfs_config=HDFS_CONFIG, db_client=db_client)
        bench_runner.run_spark_sql_benchmark(spark)

        logging.info("Spark Batch Pipeline completed successfully.")
    finally:
        spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
    run_spark_batch_pipeline()
