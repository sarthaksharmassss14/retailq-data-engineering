"""RetailQ Lakeflow Spark Declarative Pipeline (Bronze -> Silver -> Gold Star Schema).

Usage in Databricks Lakeflow Pipelines:
  - Configure Pipeline Target Catalog: `workspace` (or your Unity Catalog name)
  - Add this file as the pipeline source code.
  - Set configuration `retailq.bronze_schema = retailq_bronze` and
    `retailq.volume_path = /Volumes/workspace/retailq_bronze/transactions_raw`.
"""

from __future__ import annotations

from pyspark import pipelines as dp
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

from transformations.dq_rules import (
    INVENTORY_DQ_EXPECTATIONS,
    PRODUCT_DQ_EXPECTATIONS,
    TRANSACTION_DQ_EXPECTATIONS,
)

spark = SparkSession.getActiveSession() or SparkSession.builder.getOrCreate()

CATALOG = spark.conf.get("retailq.catalog", "workspace")
BRONZE_SCHEMA = spark.conf.get("retailq.bronze_schema", "retailq_bronze")
VOLUME_PATH = spark.conf.get(
    "retailq.volume_path", f"/Volumes/{CATALOG}/{BRONZE_SCHEMA}/transactions_raw"
)


# ==============================================================================
# BRONZE LAYER (Raw Staging Views / Auto Loader Streaming Table)
# ==============================================================================
@dp.table(
    name="bronze_transactions_autoloader",
    comment="Incremental raw transactions ingested from Unity Catalog Volume via Auto Loader",
)
def bronze_transactions_autoloader():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", "true")
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .load(VOLUME_PATH)
        .withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_system", F.lit("autoloader_volume"))
    )


@dp.view(name="stg_product_catalog")
def stg_product_catalog():
    return spark.readStream.table(f"{CATALOG}.{BRONZE_SCHEMA}.product_catalog")


@dp.view(name="stg_inventory")
def stg_inventory():
    return spark.readStream.table(f"{CATALOG}.{BRONZE_SCHEMA}.inventory")


@dp.view(name="stg_sf_account")
def stg_sf_account():
    return spark.readStream.table(f"{CATALOG}.{BRONZE_SCHEMA}.sf_account")


@dp.view(name="stg_sf_opportunity")
def stg_sf_opportunity():
    return spark.readStream.table(f"{CATALOG}.{BRONZE_SCHEMA}.sf_opportunity")


# ==============================================================================
# SILVER LAYER — DQ VALIDATION, QUARANTINE & SCD TYPE 1 / TYPE 2
# ==============================================================================
def _product_dq_reason_col():
    return F.concat_ws(
        ";",
        F.when(F.col("product_id").isNull() | (F.trim("product_id") == ""), F.lit("NULL_PRODUCT_ID")),
        F.when(F.col("product_name").isNull() | (F.trim("product_name") == ""), F.lit("NULL_PRODUCT_NAME")),
        F.when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), F.lit("NON_POSITIVE_UNIT_PRICE")),
        F.when(~F.col("category").isin("Electronics", "Apparel", "Home & Kitchen", "Footwear", "Beauty", "Sports"), F.lit("INVALID_CATEGORY")),
    )


@dp.table(
    name="silver_product_catalog_quarantine",
    comment="Product catalog rows failing Silver DQ expectations",
)
def silver_product_catalog_quarantine():
    return (
        dp.read_stream("stg_product_catalog")
        .withColumn("dq_failure_reason", _product_dq_reason_col())
        .filter(F.col("dq_failure_reason") != "")
        .withColumn("dq_status", F.lit("QUARANTINED"))
    )


@dp.view(name="silver_product_catalog_valid")
@dp.expect_all_or_drop(PRODUCT_DQ_EXPECTATIONS)
def silver_product_catalog_valid():
    return (
        dp.read_stream("stg_product_catalog")
        .withColumn("product_name", F.trim(F.col("product_name")))
        .withColumn("category", F.trim(F.col("category")))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("updated_at", F.col("updated_at").cast("timestamp"))
    )


dp.create_streaming_table(
    name="silver_product_catalog_scd2",
    comment="SCD Type 2 history of validated product catalog records",
)

dp.create_auto_cdc_flow(
    target="silver_product_catalog_scd2",
    source="silver_product_catalog_valid",
    keys=["product_id"],
    sequence_by=F.col("updated_at"),
    stored_as_scd_type="2",
)


@dp.materialized_view(
    name="silver_product_catalog",
    comment="Current active snapshot of validated product catalog (from SCD2)",
)
def silver_product_catalog():
    return dp.read("silver_product_catalog_scd2").filter(F.col("__END_AT").isNull())


@dp.table(
    name="silver_inventory_quarantine",
    comment="Inventory rows failing Silver DQ expectations",
)
def silver_inventory_quarantine():
    reason = F.concat_ws(
        ";",
        F.when(F.col("inventory_id").isNull() | (F.trim("inventory_id") == ""), F.lit("NULL_INVENTORY_ID")),
        F.when(F.col("product_id").isNull() | (F.trim("product_id") == ""), F.lit("NULL_PRODUCT_ID")),
        F.when(F.col("store_id").isNull() | (F.trim("store_id") == ""), F.lit("NULL_STORE_ID")),
        F.when(F.col("stock_quantity").isNull() | (F.col("stock_quantity") < 0), F.lit("NEGATIVE_STOCK_QUANTITY")),
    )
    return (
        dp.read_stream("stg_inventory")
        .withColumn("dq_failure_reason", reason)
        .filter(F.col("dq_failure_reason") != "")
        .withColumn("dq_status", F.lit("QUARANTINED"))
    )


@dp.view(name="silver_inventory_valid")
@dp.expect_all_or_drop(INVENTORY_DQ_EXPECTATIONS)
def silver_inventory_valid():
    return (
        dp.read_stream("stg_inventory")
        .withColumn("stock_quantity", F.col("stock_quantity").cast("int"))
        .withColumn("reorder_level", F.col("reorder_level").cast("int"))
        .withColumn("is_low_stock", F.col("stock_quantity") <= F.col("reorder_level"))
        .withColumn("last_stock_update", F.col("last_stock_update").cast("timestamp"))
    )


dp.create_streaming_table(
    name="silver_inventory",
    comment="SCD Type 1 latest validated store/warehouse inventory levels",
)

dp.create_auto_cdc_flow(
    target="silver_inventory",
    source="silver_inventory_valid",
    keys=["inventory_id"],
    sequence_by=F.col("last_stock_update"),
    stored_as_scd_type="1",
)


dp.create_streaming_table(name="silver_sf_account", comment="SCD Type 1 cleansed CRM accounts")
dp.create_auto_cdc_flow(
    target="silver_sf_account",
    source="stg_sf_account",
    keys=["Id"],
    sequence_by=F.col("LastModifiedDate"),
    stored_as_scd_type="1",
)

dp.create_streaming_table(name="silver_sf_opportunity", comment="SCD Type 1 cleansed CRM opportunities")
dp.create_auto_cdc_flow(
    target="silver_sf_opportunity",
    source="stg_sf_opportunity",
    keys=["Id"],
    sequence_by=F.col("LastModifiedDate"),
    stored_as_scd_type="1",
)


@dp.table(
    name="silver_transactions_quarantine",
    comment="Transaction events failing Silver DQ rules",
)
def silver_transactions_quarantine():
    reason = F.concat_ws(
        ";",
        F.when(F.col("transaction_id").isNull() | (F.trim("transaction_id") == ""), F.lit("NULL_TRANSACTION_ID")),
        F.when(F.col("product_id").isNull() | (F.trim("product_id") == ""), F.lit("NULL_PRODUCT_ID")),
        F.when(F.col("store_id").isNull() | (F.trim("store_id") == ""), F.lit("NULL_STORE_ID")),
        F.when(F.col("quantity").isNull() | (F.col("quantity") <= 0), F.lit("NON_POSITIVE_QUANTITY")),
        F.when(F.col("unit_price").isNull() | (F.col("unit_price") <= 0), F.lit("NON_POSITIVE_UNIT_PRICE")),
    )
    return (
        dp.read_stream("bronze_transactions_autoloader")
        .withColumn("dq_failure_reason", reason)
        .filter(F.col("dq_failure_reason") != "")
        .withColumn("dq_status", F.lit("QUARANTINED"))
    )


@dp.materialized_view(
    name="silver_transactions",
    comment="Deduplicated, DQ-validated retail transactions",
)
@dp.expect_all_or_drop(TRANSACTION_DQ_EXPECTATIONS)
def silver_transactions():
    raw = (
        dp.read("bronze_transactions_autoloader")
        .withColumn("transaction_ts", F.col("transaction_ts").cast("timestamp"))
        .withColumn("quantity", F.col("quantity").cast("int"))
        .withColumn("unit_price", F.col("unit_price").cast("double"))
        .withColumn("discount_amount", F.coalesce(F.col("discount_amount").cast("double"), F.lit(0.0)))
    )
    win = Window.partitionBy("transaction_id").orderBy(F.col("_ingested_at").desc())
    return (
        raw.withColumn("_rn", F.row_number().over(win))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .withColumn("gross_revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn(
            "net_revenue",
            F.round(F.greatest(F.col("gross_revenue") - F.col("discount_amount"), F.lit(0.0)), 2),
        )
    )


# ==============================================================================
# GOLD LAYER — STAR SCHEMA (1 FACT + 3 DIMENSIONS)
# ==============================================================================
@dp.materialized_view(
    name="dim_product",
    comment="Gold product dimension enriched with aggregated stock and reorder alerts",
)
def dim_product():
    prod = dp.read("silver_product_catalog")
    inv_agg = (
        dp.read("silver_inventory")
        .groupBy("product_id")
        .agg(
            F.sum("stock_quantity").alias("total_stock_quantity"),
            F.sum(F.when(F.col("is_low_stock"), 1).otherwise(0)).alias("low_stock_locations"),
        )
    )
    return (
        prod.join(inv_agg, on="product_id", how="left")
        .select(
            "product_id",
            "product_name",
            "category",
            "subcategory",
            "brand",
            "unit_price",
            "supplier_name",
            "launch_date",
            "is_active",
            F.coalesce(F.col("total_stock_quantity"), F.lit(0)).alias("total_stock_quantity"),
            (F.coalesce(F.col("low_stock_locations"), F.lit(0)) > 0).alias("has_low_stock_alert"),
        )
    )


@dp.materialized_view(
    name="dim_account",
    comment="Gold CRM account dimension enriched with Salesforce opportunity pipeline metrics",
)
def dim_account():
    acc = dp.read("silver_sf_account")
    opp_agg = (
        dp.read("silver_sf_opportunity")
        .groupBy("AccountId")
        .agg(
            F.count("*").alias("opportunity_count"),
            F.round(
                F.sum(F.when(F.col("StageName") == "Closed Won", F.col("Amount")).otherwise(0.0)),
                2,
            ).alias("closed_won_amount"),
            F.round(
                F.sum(F.when(F.col("StageName") != "Closed Won", F.col("Amount")).otherwise(0.0)),
                2,
            ).alias("open_pipeline_amount"),
        )
    )
    return (
        acc.join(opp_agg, acc.Id == opp_agg.AccountId, how="left")
        .select(
            F.col("Id").alias("account_id"),
            F.col("Name").alias("account_name"),
            F.col("Type").alias("account_type"),
            F.col("Industry").alias("industry"),
            F.col("BillingCity").alias("billing_city"),
            F.col("BillingState").alias("billing_state"),
            F.col("BillingCountry").alias("billing_country"),
            F.col("Segment").alias("segment"),
            F.coalesce(F.col("AnnualRevenue"), F.lit(0.0)).alias("annual_revenue"),
            F.coalesce(F.col("opportunity_count"), F.lit(0)).alias("opportunity_count"),
            F.coalesce(F.col("closed_won_amount"), F.lit(0.0)).alias("closed_won_amount"),
            F.coalesce(F.col("open_pipeline_amount"), F.lit(0.0)).alias("open_pipeline_amount"),
        )
    )


@dp.materialized_view(
    name="dim_date",
    comment="Gold calendar dimension derived from transaction dates",
)
def dim_date():
    return (
        dp.read("silver_transactions")
        .select(F.to_date("transaction_ts").alias("full_date"))
        .distinct()
        .withColumn("date_key", F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("full_date"))
        .withColumn("quarter", F.quarter("full_date"))
        .withColumn("month", F.month("full_date"))
        .withColumn("month_name", F.date_format("full_date", "MMMM"))
        .withColumn("day_of_week", F.date_format("full_date", "EEEE"))
        .withColumn("is_weekend", F.dayofweek("full_date").isin(1, 7))
    )


@dp.materialized_view(
    name="fact_sales",
    comment="Gold sales fact table at transaction line-item grain",
)
def fact_sales():
    txns = dp.read("silver_transactions")
    prods = dp.read("silver_product_catalog").select("product_id")
    accts = dp.read("silver_sf_account").select(F.col("Id").alias("account_id"))

    return (
        txns.join(prods, on="product_id", how="inner")
        .join(accts, on="account_id", how="inner")
        .withColumn("date_key", F.date_format("transaction_ts", "yyyyMMdd").cast("int"))
        .select(
            "transaction_id",
            "date_key",
            "transaction_ts",
            "product_id",
            "account_id",
            "store_id",
            "channel",
            "payment_method",
            "quantity",
            "unit_price",
            "discount_amount",
            "gross_revenue",
            "net_revenue",
        )
    )
