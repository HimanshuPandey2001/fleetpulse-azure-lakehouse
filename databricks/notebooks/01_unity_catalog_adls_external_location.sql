-- Databricks notebook source
-- =============================================================================
-- 01_unity_catalog_adls_external_location.sql
-- Modern Azure Databricks Governance (Replaces legacy `dbutils.fs.mount`!).
-- Binds Unity Catalog Storage Credential to the Access Connector Managed
-- Identity provisioned in `infra/main.bicep`, then creates governed External
-- Locations over `abfss://` containers in ADLS Gen2.
-- =============================================================================

-- 1. Register the Managed Identity Access Connector as a Storage Credential
CREATE STORAGE CREDENTIAL IF NOT EXISTS sc_fleetpulse_adls_mi
WITH AZURE_MANAGED_IDENTITY (
  ACCESS_CONNECTOR_ID = '/subscriptions/00000000-0000-0000-0000-000000000000/resourceGroups/rg-fleetpulse-lakehouse-dev/providers/Microsoft.Databricks/accessConnectors/dbac-fleetpulse-dev'
)
COMMENT 'Passwordless Azure Managed Identity credential for FleetPulse ADLS Gen2';

-- 2. Create governed External Locations per Medallion container
CREATE EXTERNAL LOCATION IF NOT EXISTS ext_fleetpulse_landing
URL 'abfss://landing@stfleetpulsedev.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL sc_fleetpulse_adls_mi);

CREATE EXTERNAL LOCATION IF NOT EXISTS ext_fleetpulse_bronze
URL 'abfss://bronze@stfleetpulsedev.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL sc_fleetpulse_adls_mi);

CREATE EXTERNAL LOCATION IF NOT EXISTS ext_fleetpulse_silver
URL 'abfss://silver@stfleetpulsedev.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL sc_fleetpulse_adls_mi);

CREATE EXTERNAL LOCATION IF NOT EXISTS ext_fleetpulse_gold
URL 'abfss://gold@stfleetpulsedev.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL sc_fleetpulse_adls_mi);

CREATE EXTERNAL LOCATION IF NOT EXISTS ext_fleetpulse_checkpoints
URL 'abfss://checkpoints@stfleetpulsedev.dfs.core.windows.net/'
WITH (STORAGE CREDENTIAL sc_fleetpulse_adls_mi);

-- 3. Create Catalog & Medallion Schemas
CREATE CATALOG IF NOT EXISTS fleetpulse_prod;
CREATE SCHEMA IF NOT EXISTS fleetpulse_prod.bronze
  MANAGED LOCATION 'abfss://bronze@stfleetpulsedev.dfs.core.windows.net/uc_managed/';
CREATE SCHEMA IF NOT EXISTS fleetpulse_prod.silver
  MANAGED LOCATION 'abfss://silver@stfleetpulsedev.dfs.core.windows.net/uc_managed/';
CREATE SCHEMA IF NOT EXISTS fleetpulse_prod.gold
  MANAGED LOCATION 'abfss://gold@stfleetpulsedev.dfs.core.windows.net/uc_managed/';

-- 4. Least-Privilege Grants
GRANT USE CATALOG ON CATALOG fleetpulse_prod TO `data-engineering-team`;
GRANT USE SCHEMA, SELECT ON SCHEMA fleetpulse_prod.gold TO `supply-chain-analysts`;
