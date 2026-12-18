-- Databricks notebook source
-- =============================================================================
-- 04_gold_coldchain_sla_and_liquid_clustering.sql
-- Builds the Gold Kimball Star Schema using Delta Lake Liquid Clustering
-- (`CLUSTER BY (dispatch_date, origin_hub_id)`) for sub-second Power BI
-- DirectLake & Synapse Serverless query pruning without rigid Hive partitions.
-- =============================================================================

CREATE TABLE IF NOT EXISTS fleetpulse_prod.gold.fact_shipment_coldchain_sla (
  shipment_id                   STRING NOT NULL,
  dispatch_date                 DATE   NOT NULL,
  origin_hub_sk                 STRING NOT NULL,
  origin_hub_id                 STRING NOT NULL,
  hub_tier_at_dispatch          STRING NOT NULL,
  carrier_id                    STRING NOT NULL,
  cargo_category                STRING NOT NULL,
  cargo_value_inr               DOUBLE NOT NULL,
  excursion_ping_count          BIGINT NOT NULL,
  coldchain_compliance_status   STRING NOT NULL,
  sla_delay_hours               DOUBLE NOT NULL,
  gross_freight_inr             DOUBLE NOT NULL,
  sla_delay_penalty_inr         DOUBLE NOT NULL,
  coldchain_spoilage_claim_inr  DOUBLE NOT NULL,
  net_carrier_payout_inr        DOUBLE NOT NULL
)
USING DELTA
CLUSTER BY (dispatch_date, origin_hub_id)
TBLPROPERTIES (
  'delta.enableDeletionVectors' = 'true',
  'delta.autoOptimize.optimizeWrite' = 'true'
);

-- Compact small incremental streaming/batch files using Liquid Clustering
OPTIMIZE fleetpulse_prod.gold.fact_shipment_coldchain_sla;
