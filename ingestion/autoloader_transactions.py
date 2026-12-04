"""Databricks Auto Loader notebook script for incremental transaction ingestion.

Run inside a Databricks notebook or job task when transaction files are staged in
`/Volumes/workspace/retailq_bronze/transactions_raw`.
"""

from __future__ import annotations


def run_autoloader(
    spark,
    source_path: str = "/Volumes/workspace/retailq_bronze/transactions_raw",
    checkpoint_path: str = "/Volumes/workspace/retailq_bronze/transactions_raw/_checkpoints/transactions",
    target_table: str = "workspace.retailq_bronze.transactions",
) -> None:
    """Stream JSON/CSV retail transactions into Bronze Delta table via Auto Loader."""
    from pyspark.sql import functions as F

    stream_df = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaLocation", f"{checkpoint_path}/schema")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(source_path)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit("autoloader_volume"))
    )

    query = (
        stream_df.writeStream.format("delta")
        .option("checkpointLocation", checkpoint_path)
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target_table)
    )
    query.awaitTermination()


if __name__ == "__main__":
    from pyspark.sql import SparkSession

    spark_session = SparkSession.builder.appName("RetailQ_AutoLoader_Transactions").getOrCreate()
    run_autoloader(spark_session)
