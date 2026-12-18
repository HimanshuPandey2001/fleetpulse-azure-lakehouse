# Databricks notebook source
# ==============================================================================
# 02_eventhubs_structured_streaming_bronze.py
# Reads real-time Reefer IoT Telemetry from Azure Event Hubs (`eh-iot-telemetry`)
# over the Kafka-compatible TLS 1.2 endpoint (`port 9093`), using a Key Vault-
# backed Databricks Secret Scope (`kv-fleetpulse-scope`) and `availableNow=True`
# incremental cost-efficient streaming triggers.
# ==============================================================================

from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DoubleType, StringType, StructField, StructType

dbutils.widgets.text("adls_account", "stfleetpulsedev")  # noqa: F821
dbutils.widgets.text("catalog_name", "fleetpulse_prod")  # noqa: F821

adls_account = dbutils.widgets.get("adls_account")  # noqa: F821
catalog_name = dbutils.widgets.get("catalog_name")  # noqa: F821

eh_namespace = "ehns-fleetpulse-dev"
eh_name = "eh-iot-telemetry"
eh_conn_str = dbutils.secrets.get(scope="kv-fleetpulse-scope", key="eventhub-iot-conn-str")  # noqa: F821

kafka_sasl_jaas = (
    'kafkashaded.org.apache.kafka.common.security.plain.PlainLoginModule required '
    f'username="$ConnectionString" password="{eh_conn_str}";'
)

TELEMETRY_SCHEMA = StructType(
    [
        StructField("telemetry_id", StringType(), False),
        StructField("shipment_id", StringType(), True),
        StructField("vehicle_id", StringType(), True),
        StructField("reefer_temp_c", DoubleType(), False),
        StructField("ambient_temp_c", DoubleType(), False),
        StructField("door_open", BooleanType(), True),
        StructField("battery_pct", DoubleType(), True),
        StructField("speed_kmph", DoubleType(), True),
        StructField("event_ts", StringType(), False),
        StructField("enqueued_ts", StringType(), False),
    ]
)

raw_eh_stream = (
    spark.readStream.format("kafka")  # noqa: F821
    .option("kafka.bootstrap.servers", f"{eh_namespace}.servicebus.windows.net:9093")
    .option("subscribe", eh_name)
    .option("kafka.sasl.mechanism", "PLAIN")
    .option("kafka.security.protocol", "SASL_SSL")
    .option("kafka.sasl.jaas.config", kafka_sasl_jaas)
    .option("kafka.group.id", "cg-databricks-bronze")
    .option("startingOffsets", "earliest")
    .load()
)

parsed_bronze = (
    raw_eh_stream.select(
        F.from_json(F.col("value").cast("string"), TELEMETRY_SCHEMA).alias("payload"),
        F.col("partition").alias("eh_partition_id"),
        F.col("offset").alias("eh_sequence_number"),
        F.col("timestamp").alias("eh_broker_enqueued_ts"),
        F.current_timestamp().alias("ingested_at"),
    )
    .select("payload.*", "eh_partition_id", "eh_sequence_number", "eh_broker_enqueued_ts", "ingested_at")
)

checkpoint_uri = f"abfss://checkpoints@{adls_account}.dfs.core.windows.net/streams/bronze_iot_telemetry/"

(
    parsed_bronze.writeStream.format("delta")
    .outputMode("append")
    .option("checkpointLocation", checkpoint_uri)
    .option("mergeSchema", "true")
    .trigger(availableNow=True)
    .toTable(f"{catalog_name}.bronze.iot_telemetry")
)
