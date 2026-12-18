-- =============================================================================
-- 02_silver_cdc_and_stream_merge.sql
-- Idempotent Silver Transformations:
--   1. `dim_hub_scd2` : Full CDC (`I`, `U`, `D`) deduplication + LEAD() SCD Type-2
--   2. `dim_carrier`  : SCD Type-1 latest contract overwrite
--   3. `silver_shipments` : Monotonic state-machine upsert (protects DELIVERED
--      from out-of-order DISPATCHED replays + handles schema evolution defaults)
--   4. `silver_iot_telemetry` & `silver_quarantine_telemetry` : Deduplication +
--      15-minute Event-Time Watermark & physical sensor bounds (-80 C .. +65 C).
-- =============================================================================

-- 1. Rebuild SCD Type-2 Cold Storage Hub Dimension deterministically
DELETE FROM dim_hub_scd2;

INSERT INTO dim_hub_scd2 (
    hub_sk, hub_id, hub_name, region, city,
    cold_chain_tier, pallet_capacity,
    effective_from, effective_to, is_current, is_deleted
)
WITH dedup_hubs AS (
    SELECT
        hub_id,
        hub_name,
        region,
        city,
        cold_chain_tier,
        pallet_capacity,
        op,
        updated_at,
        ROW_NUMBER() OVER (
            PARTITION BY hub_id, updated_at, op
            ORDER BY ingested_at DESC, record_hash DESC
        ) AS rn
    FROM bronze_hubs_cdc
),
versioned_hubs AS (
    SELECT
        hub_id,
        hub_name,
        region,
        city,
        cold_chain_tier,
        pallet_capacity,
        op,
        updated_at AS effective_from,
        LEAD(updated_at) OVER (
            PARTITION BY hub_id
            ORDER BY updated_at ASC
        ) AS effective_to,
        LEAD(op) OVER (
            PARTITION BY hub_id
            ORDER BY updated_at ASC
        ) AS next_op
    FROM dedup_hubs
    WHERE rn = 1
)
SELECT
    hub_id || '@' || effective_from AS hub_sk,
    hub_id,
    hub_name,
    region,
    city,
    cold_chain_tier,
    pallet_capacity,
    effective_from,
    effective_to,
    CASE WHEN effective_to IS NULL THEN 1 ELSE 0 END AS is_current,
    CASE WHEN next_op = 'D' THEN 1 ELSE 0 END AS is_deleted
FROM versioned_hubs
WHERE op != 'D';

-- 2. SCD Type-1 Carrier Dimension Upsert
INSERT INTO dim_carrier (
    carrier_id, carrier_name, fleet_tier,
    rate_per_km_inr, sla_penalty_per_hr_inr, spoilage_liability_pct, updated_at
)
SELECT
    carrier_id,
    carrier_name,
    fleet_tier,
    rate_per_km_inr,
    sla_penalty_per_hr_inr,
    spoilage_liability_pct,
    updated_at
FROM (
    SELECT
        carrier_id,
        carrier_name,
        fleet_tier,
        rate_per_km_inr,
        sla_penalty_per_hr_inr,
        spoilage_liability_pct,
        updated_at,
        ROW_NUMBER() OVER (
            PARTITION BY carrier_id
            ORDER BY updated_at DESC, ingested_at DESC
        ) AS rn
    FROM bronze_carrier_contracts
) latest_carriers
WHERE rn = 1
ON CONFLICT (carrier_id) DO UPDATE SET
    carrier_name           = excluded.carrier_name,
    fleet_tier             = excluded.fleet_tier,
    rate_per_km_inr        = excluded.rate_per_km_inr,
    sla_penalty_per_hr_inr = excluded.sla_penalty_per_hr_inr,
    spoilage_liability_pct = excluded.spoilage_liability_pct,
    updated_at             = excluded.updated_at
WHERE excluded.updated_at >= dim_carrier.updated_at;

-- 3. Stateful Shipment Lifecycle Upsert (Monotonic status_rank guards against stale replays)
INSERT INTO silver_shipments (
    shipment_id, origin_hub_id, destination_city, carrier_id, vehicle_id,
    cargo_category, cargo_value_inr, route_distance_km, min_temp_c, max_temp_c,
    shipment_status, status_rank, dispatch_ts, promised_delivery_ts, delivered_ts,
    dispatch_epoch_sec, promised_epoch_sec, delivered_epoch_sec,
    packaging_type, route_corridor, updated_at
)
SELECT
    shipment_id,
    origin_hub_id,
    destination_city,
    carrier_id,
    vehicle_id,
    cargo_category,
    cargo_value_inr,
    route_distance_km,
    min_temp_c,
    max_temp_c,
    shipment_status,
    status_rank,
    dispatch_ts,
    promised_delivery_ts,
    delivered_ts,
    dispatch_epoch_sec,
    promised_epoch_sec,
    delivered_epoch_sec,
    COALESCE(packaging_type, 'STANDARD_INSULATED_BOX') AS packaging_type,
    COALESCE(route_corridor, 'UNASSIGNED_CORRIDOR')    AS route_corridor,
    updated_at
FROM (
    SELECT
        b.*,
        CASE b.shipment_status
            WHEN 'DISPATCHED' THEN 1
            WHEN 'IN_TRANSIT' THEN 2
            WHEN 'DELIVERED'  THEN 3
            WHEN 'CANCELLED'  THEN 3
            ELSE 0
        END AS status_rank,
        ROW_NUMBER() OVER (
            PARTITION BY b.shipment_id
            ORDER BY
                CASE b.shipment_status
                    WHEN 'DISPATCHED' THEN 1
                    WHEN 'IN_TRANSIT' THEN 2
                    WHEN 'DELIVERED'  THEN 3
                    WHEN 'CANCELLED'  THEN 3
                    ELSE 0
                END DESC,
                b.updated_at DESC
        ) AS rn
    FROM bronze_shipments_cdc b
) ranked_shipments
WHERE rn = 1
ON CONFLICT (shipment_id) DO UPDATE SET
    shipment_status      = excluded.shipment_status,
    status_rank          = excluded.status_rank,
    delivered_ts         = COALESCE(excluded.delivered_ts, silver_shipments.delivered_ts),
    delivered_epoch_sec  = COALESCE(excluded.delivered_epoch_sec, silver_shipments.delivered_epoch_sec),
    packaging_type       = excluded.packaging_type,
    route_corridor       = excluded.route_corridor,
    updated_at           = excluded.updated_at
WHERE excluded.status_rank >= silver_shipments.status_rank;

-- 4A. Route Malformed, Missing-Key, Sensor-Fault, or Beyond-Watermark (> 15 min) Telemetry to Dead-Letter Quarantine
INSERT INTO silver_quarantine_telemetry (
    telemetry_id, shipment_id, vehicle_id, reefer_temp_c,
    event_ts, enqueued_ts, ingestion_lag_minutes,
    rejection_reason, eh_partition_id, eh_sequence_number
)
SELECT
    telemetry_id,
    shipment_id,
    vehicle_id,
    reefer_temp_c,
    event_ts,
    enqueued_ts,
    lag_min AS ingestion_lag_minutes,
    CASE
        WHEN shipment_id IS NULL OR TRIM(shipment_id) = ''
            THEN 'MISSING_BUSINESS_KEY'
        WHEN reefer_temp_c < -80.0 OR reefer_temp_c > 65.0
            THEN 'SENSOR_TEMP_OUT_OF_PHYSICAL_RANGE'
        WHEN lag_min > 15.0
            THEN 'LATE_ARRIVAL_EXCEEDED_15M_WATERMARK'
        ELSE 'UNKNOWN_QUALITY_VIOLATION'
    END AS rejection_reason,
    eh_partition_id,
    eh_sequence_number
FROM (
    SELECT
        t.*,
        ROUND((t.enqueued_epoch_sec - t.event_epoch_sec) / 60.0, 2) AS lag_min,
        ROW_NUMBER() OVER (
            PARTITION BY t.telemetry_id
            ORDER BY t.enqueued_epoch_sec ASC, t.eh_sequence_number ASC
        ) AS rn
    FROM bronze_iot_telemetry t
) dedup_t
WHERE rn = 1
  AND (
      shipment_id IS NULL
      OR TRIM(shipment_id) = ''
      OR reefer_temp_c < -80.0
      OR reefer_temp_c > 65.0
      OR lag_min > 15.0
  )
ON CONFLICT (telemetry_id) DO NOTHING;

-- 4B. Merge Valid Watermarked Telemetry into Conformed Silver Stream Table
INSERT INTO silver_iot_telemetry (
    telemetry_id, shipment_id, vehicle_id, reefer_temp_c, ambient_temp_c,
    door_open, battery_pct, speed_kmph, event_ts, enqueued_ts,
    ingestion_lag_minutes, eh_partition_id, eh_sequence_number
)
SELECT
    telemetry_id,
    shipment_id,
    vehicle_id,
    reefer_temp_c,
    ambient_temp_c,
    door_open,
    battery_pct,
    speed_kmph,
    event_ts,
    enqueued_ts,
    lag_min AS ingestion_lag_minutes,
    eh_partition_id,
    eh_sequence_number
FROM (
    SELECT
        t.*,
        ROUND((t.enqueued_epoch_sec - t.event_epoch_sec) / 60.0, 2) AS lag_min,
        ROW_NUMBER() OVER (
            PARTITION BY t.telemetry_id
            ORDER BY t.enqueued_epoch_sec ASC, t.eh_sequence_number ASC
        ) AS rn
    FROM bronze_iot_telemetry t
) dedup_valid
WHERE rn = 1
  AND shipment_id IS NOT NULL
  AND TRIM(shipment_id) != ''
  AND reefer_temp_c BETWEEN -80.0 AND 65.0
  AND lag_min <= 15.0
ON CONFLICT (telemetry_id) DO NOTHING;
