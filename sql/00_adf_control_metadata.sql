-- =============================================================================
-- 00_adf_control_metadata.sql
-- Control-plane metadata tables for Metadata-Driven Azure Data Factory (ADF)
-- and Azure Event Hubs Consumer Group offset auditing.
-- Compatible with SQLite 3.35+ and PostgreSQL 16 / Azure SQL.
-- =============================================================================

CREATE TABLE IF NOT EXISTS adf_ingestion_config (
    config_id            INTEGER PRIMARY KEY,
    source_system        TEXT NOT NULL,
    source_entity        TEXT NOT NULL UNIQUE,
    watermark_column     TEXT NOT NULL,
    last_watermark_value TEXT NOT NULL,
    adls_container       TEXT NOT NULL,
    adls_directory       TEXT NOT NULL,
    is_active            INTEGER NOT NULL DEFAULT 1,
    last_updated_at      TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS adf_pipeline_runs (
    pipeline_run_id      TEXT NOT NULL,
    pipeline_name        TEXT NOT NULL,
    source_entity        TEXT NOT NULL,
    wave_label           TEXT NOT NULL,
    rows_copied          INTEGER NOT NULL,
    previous_watermark   TEXT NOT NULL,
    new_watermark        TEXT NOT NULL,
    adls_target_uri      TEXT NOT NULL,
    run_status           TEXT NOT NULL,
    executed_at          TEXT NOT NULL,
    PRIMARY KEY (pipeline_run_id, source_entity)
);

CREATE TABLE IF NOT EXISTS eh_consumer_checkpoints (
    eventhub_name        TEXT NOT NULL,
    consumer_group       TEXT NOT NULL,
    partition_id         INTEGER NOT NULL,
    committed_seq_no     INTEGER NOT NULL,
    updated_at           TEXT NOT NULL,
    PRIMARY KEY (eventhub_name, consumer_group, partition_id)
);

-- Seed initial low-watermarks (`1970-01-01T00:00:00Z`) on first bootstrap only
INSERT INTO adf_ingestion_config (
    config_id, source_system, source_entity, watermark_column,
    last_watermark_value, adls_container, adls_directory, is_active, last_updated_at
) VALUES
    (1, 'AZURESQL_ERP', 'cold_storage_hubs_cdc', 'updated_at', '1970-01-01T00:00:00Z', 'landing', 'erp/cold_storage_hubs_cdc', 1, '2026-06-01T00:00:00Z'),
    (2, 'AZURESQL_ERP', 'carrier_contracts',     'updated_at', '1970-01-01T00:00:00Z', 'landing', 'erp/carrier_contracts',     1, '2026-06-01T00:00:00Z'),
    (3, 'AZURESQL_ERP', 'erp_shipments_cdc',     'updated_at', '1970-01-01T00:00:00Z', 'landing', 'erp/erp_shipments_cdc',     1, '2026-06-01T00:00:00Z')
ON CONFLICT (config_id) DO NOTHING;
