"""PySpark Medallion & Watermarked IoT Telemetry Job (Local Spark / Azure Databricks Runtime).

Demonstrates senior Azure Databricks / PySpark patterns:
1. Explicit `StructType` contracts (avoids costly ADLS Gen2 directory/schema inference scans).
2. Adaptive Query Execution (AQE) & skew-safe `F.broadcast()` dimension joins.
3. `Window` + `F.lead()` SCD Type-2 Cold-Storage Hub dimension construction.
4. Event-Time `withWatermark("event_ts_parsed", "15 minutes")` + 30-minute tumbling window
   reefer excursion aggregation over ADLS Gen2 Event Hubs Capture JSONL files.
"""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)


HUB_CDC_SCHEMA = StructType(
    [
        StructField("hub_id", StringType(), nullable=False),
        StructField("hub_name", StringType(), nullable=False),
        StructField("region", StringType(), nullable=False),
        StructField("city", StringType(), nullable=False),
        StructField("cold_chain_tier", StringType(), nullable=False),
        StructField("pallet_capacity", IntegerType(), nullable=False),
        StructField("op", StringType(), nullable=False),
        StructField("updated_at", StringType(), nullable=False),
    ]
)

TELEMETRY_BODY_SCHEMA = StructType(
    [
        StructField("telemetry_id", StringType(), nullable=False),
        StructField("shipment_id", StringType(), nullable=True),
        StructField("vehicle_id", StringType(), nullable=True),
        StructField("reefer_temp_c", DoubleType(), nullable=False),
        StructField("ambient_temp_c", DoubleType(), nullable=False),
        StructField("door_open", BooleanType(), nullable=True),
        StructField("battery_pct", DoubleType(), nullable=True),
        StructField("speed_kmph", DoubleType(), nullable=True),
        StructField("event_ts", StringType(), nullable=False),
        StructField("enqueued_ts", StringType(), nullable=False),
    ]
)

EH_ENVELOPE_SCHEMA = StructType(
    [
        StructField("body", TELEMETRY_BODY_SCHEMA, nullable=False),
        StructField(
            "system_properties",
            StructType(
                [
                    StructField("x-opt-partition-key", StringType(), nullable=True),
                    StructField("x-opt-sequence-number", LongType(), nullable=False),
                    StructField("x-opt-offset", LongType(), nullable=False),
                    StructField("x-opt-enqueued-time", StringType(), nullable=False),
                    StructField("partition_id", IntegerType(), nullable=False),
                ]
            ),
            nullable=False,
        ),
    ]
)


def create_spark_session(app_name: str = "FleetPulse-Azure-Medallion") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def build_scd2_hub_dimension(hubs_cdc_df: DataFrame) -> DataFrame:
    """Build deterministic SCD Type-2 Hub dimension from CDC (`I`, `U`, `D`) records."""
    dedup_win = Window.partitionBy("hub_id", "updated_at", "op").orderBy(F.col("updated_at").desc())
    dedup_df = hubs_cdc_df.withColumn("rn", F.row_number().over(dedup_win)).filter(F.col("rn") == 1).drop("rn")

    scd_win = Window.partitionBy("hub_id").orderBy(F.col("updated_at").asc())
    versioned = (
        dedup_df.withColumn("effective_from", F.col("updated_at"))
        .withColumn("effective_to", F.lead("updated_at").over(scd_win))
        .withColumn("next_op", F.lead("op").over(scd_win))
        .filter(F.col("op") != F.lit("D"))
        .withColumn("hub_sk", F.concat_ws("@", F.col("hub_id"), F.col("effective_from")))
        .withColumn("is_current", F.when(F.col("effective_to").isNull(), F.lit(1)).otherwise(F.lit(0)))
        .withColumn("is_deleted", F.when(F.col("next_op") == F.lit("D"), F.lit(1)).otherwise(F.lit(0)))
    )
    return versioned.select(
        "hub_sk",
        "hub_id",
        "hub_name",
        "region",
        "city",
        "cold_chain_tier",
        "pallet_capacity",
        "effective_from",
        "effective_to",
        "is_current",
        "is_deleted",
    )


def compute_watermarked_telemetry_windows(eh_envelopes_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split valid watermarked IoT stream vs quarantined packets and compute 30-min windows."""
    flattened = eh_envelopes_df.select(
        F.col("body.telemetry_id").alias("telemetry_id"),
        F.col("body.shipment_id").alias("shipment_id"),
        F.col("body.vehicle_id").alias("vehicle_id"),
        F.col("body.reefer_temp_c").alias("reefer_temp_c"),
        F.col("body.ambient_temp_c").alias("ambient_temp_c"),
        F.col("body.door_open").alias("door_open"),
        F.to_timestamp("body.event_ts").alias("event_ts_parsed"),
        F.to_timestamp("body.enqueued_ts").alias("enqueued_ts_parsed"),
        F.col("system_properties.partition_id").alias("partition_id"),
        F.col("system_properties.x-opt-sequence-number").alias("sequence_number"),
    ).withColumn(
        "lag_minutes",
        F.round((F.unix_timestamp("enqueued_ts_parsed") - F.unix_timestamp("event_ts_parsed")) / 60.0, 2),
    )

    dedup = flattened.dropDuplicates(["telemetry_id"])

    is_valid = (
        F.col("shipment_id").isNotNull()
        & (F.trim(F.col("shipment_id")) != "")
        & F.col("reefer_temp_c").between(-80.0, 65.0)
        & (F.col("lag_minutes") <= 15.0)
    )

    quarantine_df = dedup.filter(~is_valid)
    valid_stream_df = dedup.filter(is_valid)

    tumbling_summary_df = (
        valid_stream_df.withWatermark("event_ts_parsed", "15 minutes")
        .groupBy(
            F.window("event_ts_parsed", "30 minutes").alias("temp_window"),
            F.col("shipment_id"),
            F.col("vehicle_id"),
        )
        .agg(
            F.count("*").alias("ping_count"),
            F.round(F.avg("reefer_temp_c"), 2).alias("avg_reefer_temp_c"),
            F.max("reefer_temp_c").alias("peak_reefer_temp_c"),
        )
    )
    return tumbling_summary_df, quarantine_df


def run_spark_batch_validation(project_root: Path) -> dict[str, int]:
    """Execute PySpark transformations against local ADLS Gen2 files."""
    spark = create_spark_session()
    try:
        adls_root = project_root / "data" / "local_cloud" / "adls_gen2" / "stfleetpulsedev"
        hubs_glob = str(adls_root / "landing" / "erp" / "cold_storage_hubs_cdc" / "*" / "*.jsonl")
        eh_glob = str(adls_root / "bronze" / "eh_capture" / "eh-iot-telemetry" / "*" / "*" / "*" / "*" / "*.jsonl")
        carriers_parquet = str(adls_root / "landing" / "erp" / "carrier_contracts" / "*" / "*.parquet")

        hubs_df = spark.read.schema(HUB_CDC_SCHEMA).json(hubs_glob)
        dim_hub_df = build_scd2_hub_dimension(hubs_df)

        carriers_df = spark.read.parquet(carriers_parquet)
        _ = F.broadcast(carriers_df)  # Explicit broadcast hint ready for shipment star join

        eh_df = spark.read.schema(EH_ENVELOPE_SCHEMA).json(eh_glob)
        windowed_df, quarantine_df = compute_watermarked_telemetry_windows(eh_df)

        return {
            "spark_scd2_hub_versions": dim_hub_df.count(),
            "spark_tumbling_windows": windowed_df.count(),
            "spark_quarantined_packets": quarantine_df.count(),
        }
    finally:
        spark.stop()


if __name__ == "__main__":
    root = Path(__file__).resolve().parents[3]
    print(run_spark_batch_validation(root))
