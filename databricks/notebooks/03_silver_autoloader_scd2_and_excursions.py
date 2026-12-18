# Databricks notebook source
# ==============================================================================
# 03_silver_autoloader_scd2_and_excursions.py
# 1. Uses Databricks Auto Loader (`cloudFiles`) over `abfss://landing@...` with
#    `schemaEvolutionMode = addNewColumns` to ingest ADF Parquet slices into Bronze.
# 2. Builds SCD Type-2 `dim_hub_scd2`, stateful `silver_shipments` via Delta
#    `MERGE INTO`, and splits valid 15-min watermarked IoT pings vs Quarantine.
# ==============================================================================

from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

dbutils.widgets.text("adls_account", "stfleetpulsedev")  # noqa: F821
dbutils.widgets.text("catalog_name", "fleetpulse_prod")  # noqa: F821

adls_account = dbutils.widgets.get("adls_account")  # noqa: F821
catalog_name = dbutils.widgets.get("catalog_name")  # noqa: F821

landing_shipments_uri = f"abfss://landing@{adls_account}.dfs.core.windows.net/erp/erp_shipments_cdc/"
schema_loc_uri = f"abfss://checkpoints@{adls_account}.dfs.core.windows.net/autoloader_schemas/shipments/"
ckpt_loc_uri = f"abfss://checkpoints@{adls_account}.dfs.core.windows.net/autoloader_ckpt/shipments/"

# 1. Auto Loader (`cloudFiles`) incremental ingestion with automatic schema evolution
shipments_autoloader_df = (
    spark.readStream.format("cloudFiles")  # noqa: F821
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", schema_loc_uri)
    .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
    .load(landing_shipments_uri)
    .withColumn("_source_abfss_uri", F.col("_metadata.file_path"))
    .withColumn("_ingested_at", F.current_timestamp())
)

(
    shipments_autoloader_df.writeStream.format("delta")
    .option("checkpointLocation", ckpt_loc_uri)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(f"{catalog_name}.bronze.erp_shipments_cdc")
    .awaitTermination()
)

# 2. Stateful Monotonic Shipment Merge into Silver (Delta Lake `MERGE INTO`)
bronze_shp = spark.table(f"{catalog_name}.bronze.erp_shipments_cdc")  # noqa: F821
status_rank_expr = (
    F.when(F.col("shipment_status") == "DISPATCHED", 1)
    .when(F.col("shipment_status") == "IN_TRANSIT", 2)
    .when(F.col("shipment_status").isin("DELIVERED", "CANCELLED"), 3)
    .otherwise(0)
)
ranked_win = Window.partitionBy("shipment_id").orderBy(status_rank_expr.desc(), F.col("updated_at").desc())
staged_shipments = (
    bronze_shp.withColumn("status_rank", status_rank_expr)
    .withColumn("rn", F.row_number().over(ranked_win))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

target_silver = DeltaTable.forName(spark, f"{catalog_name}.silver.shipments")  # noqa: F821
(
    target_silver.alias("tgt")
    .merge(staged_shipments.alias("src"), "tgt.shipment_id = src.shipment_id")
    .whenMatchedUpdateAll(condition="src.status_rank >= tgt.status_rank")
    .whenNotMatchedInsertAll()
    .execute()
)
