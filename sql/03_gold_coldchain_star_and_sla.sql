-- =============================================================================
-- 03_gold_coldchain_star_and_sla.sql
-- Kimball Gold Serving Layer (Synapse Serverless / Azure Databricks SQL / DW):
--   1. `fact_shipment_coldchain_sla`: Point-in-time SCD2 join + Stream-to-Batch
--      IoT thermal excursion aggregation + LAG() temp jump + Carrier Net Payout.
--   2. `gold_hub_daily_coldchain_kpis`: Daily hub performance + rolling metrics.
--   3. `gold_carrier_sla_scorecard`: Carrier SLA & cold-chain compliance ranking.
-- =============================================================================

CREATE TABLE IF NOT EXISTS fact_shipment_coldchain_sla (
    shipment_id                   TEXT PRIMARY KEY,
    dispatch_date                 TEXT NOT NULL,
    origin_hub_sk                 TEXT NOT NULL,
    origin_hub_id                 TEXT NOT NULL,
    origin_hub_name               TEXT NOT NULL,
    hub_tier_at_dispatch          TEXT NOT NULL,
    hub_capacity_at_dispatch      INTEGER NOT NULL,
    carrier_id                    TEXT NOT NULL,
    carrier_name                  TEXT NOT NULL,
    vehicle_id                    TEXT NOT NULL,
    destination_city              TEXT NOT NULL,
    cargo_category                TEXT NOT NULL,
    packaging_type                TEXT NOT NULL,
    route_corridor                TEXT NOT NULL,
    shipment_status               TEXT NOT NULL,
    cargo_value_inr               DOUBLE PRECISION NOT NULL,
    route_distance_km             DOUBLE PRECISION NOT NULL,
    allowed_min_temp_c            DOUBLE PRECISION NOT NULL,
    allowed_max_temp_c            DOUBLE PRECISION NOT NULL,
    telemetry_ping_count          INTEGER NOT NULL,
    min_observed_temp_c           DOUBLE PRECISION,
    max_observed_temp_c           DOUBLE PRECISION,
    avg_observed_temp_c           DOUBLE PRECISION,
    max_temp_jump_c               DOUBLE PRECISION NOT NULL,
    excursion_ping_count          INTEGER NOT NULL,
    coldchain_compliance_status   TEXT NOT NULL,
    sla_delay_hours               DOUBLE PRECISION NOT NULL,
    gross_freight_inr             DOUBLE PRECISION NOT NULL,
    sla_delay_penalty_inr         DOUBLE PRECISION NOT NULL,
    coldchain_spoilage_claim_inr  DOUBLE PRECISION NOT NULL,
    net_carrier_payout_inr        DOUBLE PRECISION NOT NULL
);

CREATE TABLE IF NOT EXISTS gold_hub_daily_coldchain_kpis (
    dispatch_date                 TEXT NOT NULL,
    origin_hub_id                 TEXT NOT NULL,
    origin_hub_name               TEXT NOT NULL,
    hub_tier_snapshot             TEXT NOT NULL,
    total_shipments               INTEGER NOT NULL,
    excursion_shipments           INTEGER NOT NULL,
    excursion_rate_pct            DOUBLE PRECISION NOT NULL,
    rolling_7d_excursion_rate_pct DOUBLE PRECISION NOT NULL,
    total_cargo_protected_inr     DOUBLE PRECISION NOT NULL,
    PRIMARY KEY (dispatch_date, origin_hub_id)
);

CREATE TABLE IF NOT EXISTS gold_carrier_sla_scorecard (
    carrier_id                    TEXT PRIMARY KEY,
    carrier_name                  TEXT NOT NULL,
    fleet_tier                    TEXT NOT NULL,
    total_shipments               INTEGER NOT NULL,
    on_time_shipments             INTEGER NOT NULL,
    on_time_pct                   DOUBLE PRECISION NOT NULL,
    coldchain_compliant_shipments INTEGER NOT NULL,
    coldchain_compliance_pct      DOUBLE PRECISION NOT NULL,
    gross_freight_inr             DOUBLE PRECISION NOT NULL,
    total_penalties_and_claims    DOUBLE PRECISION NOT NULL,
    net_carrier_payout_inr        DOUBLE PRECISION NOT NULL,
    reliability_rank              INTEGER NOT NULL
);

-- Refresh Gold Star Schema MVs idempotently
DELETE FROM fact_shipment_coldchain_sla;

INSERT INTO fact_shipment_coldchain_sla (
    shipment_id, dispatch_date, origin_hub_sk, origin_hub_id, origin_hub_name,
    hub_tier_at_dispatch, hub_capacity_at_dispatch, carrier_id, carrier_name,
    vehicle_id, destination_city, cargo_category, packaging_type, route_corridor,
    shipment_status, cargo_value_inr, route_distance_km,
    allowed_min_temp_c, allowed_max_temp_c,
    telemetry_ping_count, min_observed_temp_c, max_observed_temp_c, avg_observed_temp_c,
    max_temp_jump_c, excursion_ping_count, coldchain_compliance_status,
    sla_delay_hours, gross_freight_inr, sla_delay_penalty_inr,
    coldchain_spoilage_claim_inr, net_carrier_payout_inr
)
WITH telemetry_deltas AS (
    SELECT
        t.shipment_id,
        t.reefer_temp_c,
        ABS(
            t.reefer_temp_c - COALESCE(
                LAG(t.reefer_temp_c) OVER (
                    PARTITION BY t.shipment_id
                    ORDER BY t.event_ts ASC
                ),
                t.reefer_temp_c
            )
        ) AS temp_jump_c
    FROM silver_iot_telemetry t
),
stream_rollup AS (
    SELECT
        s.shipment_id,
        COUNT(td.reefer_temp_c) AS telemetry_ping_count,
        MIN(td.reefer_temp_c)   AS min_observed_temp_c,
        MAX(td.reefer_temp_c)   AS max_observed_temp_c,
        ROUND(AVG(td.reefer_temp_c), 2) AS avg_observed_temp_c,
        ROUND(COALESCE(MAX(td.temp_jump_c), 0.0), 2) AS max_temp_jump_c,
        SUM(
            CASE
                WHEN td.reefer_temp_c < s.min_temp_c OR td.reefer_temp_c > s.max_temp_c
                THEN 1 ELSE 0
            END
        ) AS excursion_ping_count
    FROM silver_shipments s
    LEFT JOIN telemetry_deltas td
        ON s.shipment_id = td.shipment_id
    GROUP BY s.shipment_id
),
enriched AS (
    SELECT
        s.shipment_id,
        SUBSTR(s.dispatch_ts, 1, 10) AS dispatch_date,
        h.hub_sk AS origin_hub_sk,
        s.origin_hub_id,
        h.hub_name AS origin_hub_name,
        h.cold_chain_tier AS hub_tier_at_dispatch,
        h.pallet_capacity AS hub_capacity_at_dispatch,
        s.carrier_id,
        c.carrier_name,
        s.vehicle_id,
        s.destination_city,
        s.cargo_category,
        s.packaging_type,
        s.route_corridor,
        s.shipment_status,
        s.cargo_value_inr,
        s.route_distance_km,
        s.min_temp_c AS allowed_min_temp_c,
        s.max_temp_c AS allowed_max_temp_c,
        COALESCE(sr.telemetry_ping_count, 0) AS telemetry_ping_count,
        sr.min_observed_temp_c,
        sr.max_observed_temp_c,
        sr.avg_observed_temp_c,
        COALESCE(sr.max_temp_jump_c, 0.0) AS max_temp_jump_c,
        COALESCE(sr.excursion_ping_count, 0) AS excursion_ping_count,
        CASE
            WHEN COALESCE(sr.excursion_ping_count, 0) >= 3 THEN 'CRITICAL_SPOILAGE_RISK'
            WHEN COALESCE(sr.excursion_ping_count, 0) BETWEEN 1 AND 2 THEN 'MINOR_TEMP_EXCURSION'
            ELSE 'COMPLIANT'
        END AS coldchain_compliance_status,
        CASE
            WHEN s.delivered_epoch_sec IS NOT NULL AND s.delivered_epoch_sec > s.promised_epoch_sec
            THEN ROUND((s.delivered_epoch_sec - s.promised_epoch_sec) / 3600.0, 2)
            ELSE 0.0
        END AS sla_delay_hours,
        ROUND(s.route_distance_km * c.rate_per_km_inr, 2) AS gross_freight_inr,
        c.sla_penalty_per_hr_inr,
        c.spoilage_liability_pct
    FROM silver_shipments s
    INNER JOIN dim_hub_scd2 h
        ON s.origin_hub_id = h.hub_id
       AND s.dispatch_ts >= h.effective_from
       AND (h.effective_to IS NULL OR s.dispatch_ts < h.effective_to)
    INNER JOIN dim_carrier c
        ON s.carrier_id = c.carrier_id
    LEFT JOIN stream_rollup sr
        ON s.shipment_id = sr.shipment_id
),
financials AS (
    SELECT
        e.*,
        ROUND(e.sla_delay_hours * e.sla_penalty_per_hr_inr, 2) AS sla_delay_penalty_inr,
        CASE
            WHEN e.coldchain_compliance_status = 'CRITICAL_SPOILAGE_RISK'
                THEN ROUND(e.cargo_value_inr * 0.05 * (e.spoilage_liability_pct / 100.0), 2)
            WHEN e.coldchain_compliance_status = 'MINOR_TEMP_EXCURSION'
                THEN ROUND(e.cargo_value_inr * 0.01 * (e.spoilage_liability_pct / 100.0), 2)
            ELSE 0.0
        END AS coldchain_spoilage_claim_inr
    FROM enriched e
)
SELECT
    shipment_id,
    dispatch_date,
    origin_hub_sk,
    origin_hub_id,
    origin_hub_name,
    hub_tier_at_dispatch,
    hub_capacity_at_dispatch,
    carrier_id,
    carrier_name,
    vehicle_id,
    destination_city,
    cargo_category,
    packaging_type,
    route_corridor,
    shipment_status,
    cargo_value_inr,
    route_distance_km,
    allowed_min_temp_c,
    allowed_max_temp_c,
    telemetry_ping_count,
    min_observed_temp_c,
    max_observed_temp_c,
    avg_observed_temp_c,
    max_temp_jump_c,
    excursion_ping_count,
    coldchain_compliance_status,
    sla_delay_hours,
    gross_freight_inr,
    sla_delay_penalty_inr,
    coldchain_spoilage_claim_inr,
    ROUND(gross_freight_inr - sla_delay_penalty_inr - coldchain_spoilage_claim_inr, 2) AS net_carrier_payout_inr
FROM financials;

-- 2. Populate Hub Daily Cold-Chain KPIs with 7-Row/Day Rolling Excursion Rate
DELETE FROM gold_hub_daily_coldchain_kpis;

INSERT INTO gold_hub_daily_coldchain_kpis (
    dispatch_date, origin_hub_id, origin_hub_name, hub_tier_snapshot,
    total_shipments, excursion_shipments, excursion_rate_pct,
    rolling_7d_excursion_rate_pct, total_cargo_protected_inr
)
WITH daily_hub AS (
    SELECT
        dispatch_date,
        origin_hub_id,
        origin_hub_name,
        MAX(hub_tier_at_dispatch) AS hub_tier_snapshot,
        COUNT(*) AS total_shipments,
        SUM(CASE WHEN excursion_ping_count > 0 THEN 1 ELSE 0 END) AS excursion_shipments,
        ROUND(
            100.0 * SUM(CASE WHEN excursion_ping_count > 0 THEN 1 ELSE 0 END) / COUNT(*),
            2
        ) AS excursion_rate_pct,
        ROUND(SUM(cargo_value_inr), 2) AS total_cargo_protected_inr
    FROM fact_shipment_coldchain_sla
    GROUP BY dispatch_date, origin_hub_id, origin_hub_name
)
SELECT
    dispatch_date,
    origin_hub_id,
    origin_hub_name,
    hub_tier_snapshot,
    total_shipments,
    excursion_shipments,
    excursion_rate_pct,
    ROUND(
        AVG(excursion_rate_pct) OVER (
            PARTITION BY origin_hub_id
            ORDER BY dispatch_date ASC
            ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ),
        2
    ) AS rolling_7d_excursion_rate_pct,
    total_cargo_protected_inr
FROM daily_hub;

-- 3. Populate Carrier SLA & Cold-Chain Reliability Scorecard
DELETE FROM gold_carrier_sla_scorecard;

INSERT INTO gold_carrier_sla_scorecard (
    carrier_id, carrier_name, fleet_tier,
    total_shipments, on_time_shipments, on_time_pct,
    coldchain_compliant_shipments, coldchain_compliance_pct,
    gross_freight_inr, total_penalties_and_claims, net_carrier_payout_inr,
    reliability_rank
)
WITH carrier_agg AS (
    SELECT
        f.carrier_id,
        f.carrier_name,
        c.fleet_tier,
        COUNT(*) AS total_shipments,
        SUM(CASE WHEN f.sla_delay_hours = 0.0 THEN 1 ELSE 0 END) AS on_time_shipments,
        ROUND(
            100.0 * SUM(CASE WHEN f.sla_delay_hours = 0.0 THEN 1 ELSE 0 END) / COUNT(*),
            2
        ) AS on_time_pct,
        SUM(CASE WHEN f.coldchain_compliance_status = 'COMPLIANT' THEN 1 ELSE 0 END) AS coldchain_compliant_shipments,
        ROUND(
            100.0 * SUM(CASE WHEN f.coldchain_compliance_status = 'COMPLIANT' THEN 1 ELSE 0 END) / COUNT(*),
            2
        ) AS coldchain_compliance_pct,
        ROUND(SUM(f.gross_freight_inr), 2) AS gross_freight_inr,
        ROUND(SUM(f.sla_delay_penalty_inr + f.coldchain_spoilage_claim_inr), 2) AS total_penalties_and_claims,
        ROUND(SUM(f.net_carrier_payout_inr), 2) AS net_carrier_payout_inr
    FROM fact_shipment_coldchain_sla f
    INNER JOIN dim_carrier c
        ON f.carrier_id = c.carrier_id
    GROUP BY f.carrier_id, f.carrier_name, c.fleet_tier
)
SELECT
    carrier_id,
    carrier_name,
    fleet_tier,
    total_shipments,
    on_time_shipments,
    on_time_pct,
    coldchain_compliant_shipments,
    coldchain_compliance_pct,
    gross_freight_inr,
    total_penalties_and_claims,
    net_carrier_payout_inr,
    DENSE_RANK() OVER (
        ORDER BY coldchain_compliance_pct DESC, on_time_pct DESC
    ) AS reliability_rank
FROM carrier_agg;
