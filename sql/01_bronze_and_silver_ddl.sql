-- =============================================================================
-- 01_bronze_and_silver_ddl.sql
-- Medallion Bronze (append-only ADLS + Event Hubs lineage) and Silver (SCD2,
-- SCD1, stateful shipment lifecycle, IoT watermarked stream + Dead-Letter Quarantine).
-- =============================================================================

-- ------------------------- BRONZE LAYER (Immutable Raw) ----------------------

CREATE TABLE IF NOT EXISTS bronze_hubs_cdc (
    record_hash       TEXT PRIMARY KEY,
    hub_id            TEXT NOT NULL,
    hub_name          TEXT NOT NULL,
    region            TEXT NOT NULL,
    city              TEXT NOT NULL,
    cold_chain_tier   TEXT NOT NULL,
    pallet_capacity   INTEGER NOT NULL,
    op                TEXT NOT NULL,
    updated_at        TEXT NOT NULL,
    wave_label        TEXT NOT NULL,
    source_abfss_uri  TEXT NOT NULL,
    ingested_at       TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze_carrier_contracts (
    record_hash             TEXT PRIMARY KEY,
    carrier_id              TEXT NOT NULL,
    carrier_name            TEXT NOT NULL,
    fleet_tier              TEXT NOT NULL,
    rate_per_km_inr         DOUBLE PRECISION NOT NULL,
    sla_penalty_per_hr_inr  DOUBLE PRECISION NOT NULL,
    spoilage_liability_pct  DOUBLE PRECISION NOT NULL,
    updated_at              TEXT NOT NULL,
    wave_label              TEXT NOT NULL,
    source_abfss_uri        TEXT NOT NULL,
    ingested_at             TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze_shipments_cdc (
    record_hash           TEXT PRIMARY KEY,
    shipment_id           TEXT NOT NULL,
    origin_hub_id         TEXT NOT NULL,
    destination_city      TEXT NOT NULL,
    carrier_id            TEXT NOT NULL,
    vehicle_id            TEXT NOT NULL,
    cargo_category        TEXT NOT NULL,
    cargo_value_inr       DOUBLE PRECISION NOT NULL,
    route_distance_km     DOUBLE PRECISION NOT NULL,
    min_temp_c            DOUBLE PRECISION NOT NULL,
    max_temp_c            DOUBLE PRECISION NOT NULL,
    shipment_status       TEXT NOT NULL,
    dispatch_ts           TEXT NOT NULL,
    promised_delivery_ts  TEXT NOT NULL,
    delivered_ts          TEXT,
    dispatch_epoch_sec    BIGINT NOT NULL,
    promised_epoch_sec    BIGINT NOT NULL,
    delivered_epoch_sec   BIGINT,
    packaging_type        TEXT,
    route_corridor        TEXT,
    updated_at            TEXT NOT NULL,
    wave_label            TEXT NOT NULL,
    source_abfss_uri      TEXT NOT NULL,
    ingested_at           TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bronze_iot_telemetry (
    eh_event_key         TEXT PRIMARY KEY,
    telemetry_id         TEXT NOT NULL,
    shipment_id          TEXT NOT NULL,
    vehicle_id           TEXT NOT NULL,
    reefer_temp_c        DOUBLE PRECISION NOT NULL,
    ambient_temp_c       DOUBLE PRECISION NOT NULL,
    door_open            INTEGER NOT NULL,
    battery_pct          DOUBLE PRECISION NOT NULL,
    speed_kmph           DOUBLE PRECISION NOT NULL,
    event_ts             TEXT NOT NULL,
    enqueued_ts          TEXT NOT NULL,
    event_epoch_sec      BIGINT NOT NULL,
    enqueued_epoch_sec   BIGINT NOT NULL,
    eh_partition_id      INTEGER NOT NULL,
    eh_sequence_number   BIGINT NOT NULL,
    eh_offset            BIGINT NOT NULL,
    ingested_at          TEXT NOT NULL
);

-- ------------------------- SILVER LAYER (Conformed & Validated) --------------

CREATE TABLE IF NOT EXISTS dim_hub_scd2 (
    hub_sk            TEXT PRIMARY KEY,
    hub_id            TEXT NOT NULL,
    hub_name          TEXT NOT NULL,
    region            TEXT NOT NULL,
    city              TEXT NOT NULL,
    cold_chain_tier   TEXT NOT NULL,
    pallet_capacity   INTEGER NOT NULL,
    effective_from    TEXT NOT NULL,
    effective_to      TEXT,
    is_current        INTEGER NOT NULL,
    is_deleted        INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_carrier (
    carrier_id              TEXT PRIMARY KEY,
    carrier_name            TEXT NOT NULL,
    fleet_tier              TEXT NOT NULL,
    rate_per_km_inr         DOUBLE PRECISION NOT NULL,
    sla_penalty_per_hr_inr  DOUBLE PRECISION NOT NULL,
    spoilage_liability_pct  DOUBLE PRECISION NOT NULL,
    updated_at              TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver_shipments (
    shipment_id           TEXT PRIMARY KEY,
    origin_hub_id         TEXT NOT NULL,
    destination_city      TEXT NOT NULL,
    carrier_id            TEXT NOT NULL,
    vehicle_id            TEXT NOT NULL,
    cargo_category        TEXT NOT NULL,
    cargo_value_inr       DOUBLE PRECISION NOT NULL,
    route_distance_km     DOUBLE PRECISION NOT NULL,
    min_temp_c            DOUBLE PRECISION NOT NULL,
    max_temp_c            DOUBLE PRECISION NOT NULL,
    shipment_status       TEXT NOT NULL,
    status_rank           INTEGER NOT NULL,
    dispatch_ts           TEXT NOT NULL,
    promised_delivery_ts  TEXT NOT NULL,
    delivered_ts          TEXT,
    dispatch_epoch_sec    BIGINT NOT NULL,
    promised_epoch_sec    BIGINT NOT NULL,
    delivered_epoch_sec   BIGINT,
    packaging_type        TEXT NOT NULL,
    route_corridor        TEXT NOT NULL,
    updated_at            TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver_iot_telemetry (
    telemetry_id           TEXT PRIMARY KEY,
    shipment_id            TEXT NOT NULL,
    vehicle_id             TEXT NOT NULL,
    reefer_temp_c          DOUBLE PRECISION NOT NULL,
    ambient_temp_c         DOUBLE PRECISION NOT NULL,
    door_open              INTEGER NOT NULL,
    battery_pct            DOUBLE PRECISION NOT NULL,
    speed_kmph             DOUBLE PRECISION NOT NULL,
    event_ts               TEXT NOT NULL,
    enqueued_ts            TEXT NOT NULL,
    ingestion_lag_minutes  DOUBLE PRECISION NOT NULL,
    eh_partition_id        INTEGER NOT NULL,
    eh_sequence_number     BIGINT NOT NULL
);

CREATE TABLE IF NOT EXISTS silver_quarantine_telemetry (
    telemetry_id           TEXT PRIMARY KEY,
    shipment_id            TEXT NOT NULL,
    vehicle_id             TEXT NOT NULL,
    reefer_temp_c          DOUBLE PRECISION NOT NULL,
    event_ts               TEXT NOT NULL,
    enqueued_ts            TEXT NOT NULL,
    ingestion_lag_minutes  DOUBLE PRECISION NOT NULL,
    rejection_reason       TEXT NOT NULL,
    eh_partition_id        INTEGER NOT NULL,
    eh_sequence_number     BIGINT NOT NULL
);
