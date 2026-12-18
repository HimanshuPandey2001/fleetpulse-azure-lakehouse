# FleetPulse — Azure Cold-Chain & IoT Lakehouse

Production-grade **Azure Data Engineering** reference platform modeling pharmaceutical & quick-commerce cold-chain logistics across India. Combines **Metadata-Driven Azure Data Factory (ADF)** batch CDC ingestion and **Azure Event Hubs** partitioned IoT streaming over **ADLS Gen2 (`abfss://`)**, **Azure Key Vault (RBAC)**, **Azure Databricks (Unity Catalog, Auto Loader, Watermarks, Liquid Clustering)**, and **Azure Bicep IaC** — with a dual-mode local emulator (**Microsoft Azurite + Offline HNS**) so the entire architecture runs and tests locally in seconds at zero cloud cost.

---

## Key Engineering Highlights

- **ADLS Gen2 (`abfss://`) + Microsoft Azurite Dual-Mode Storage**: Writes partitioned JSONL and Snappy Parquet slices across `landing`, `bronze`, `silver`, `gold`, and `checkpoints` containers with SHA-256 ETags and automated Hot -> Cool -> Archive lifecycle policies in Bicep.
- **Metadata-Driven Azure Data Factory (`adf/`)**: Replaces per-table copy pipelines with a single parameterized pipeline (`pl_metadata_driven_medallion.json`) driven by `adf_ingestion_config` high-watermarks (`Lookup` -> `ForEach` -> `Copy` -> `usp_update_watermark` -> `DatabricksNotebook`) and a 15-minute `TumblingWindowTrigger`.
- **Partitioned Azure Event Hubs Streaming + Capture**: Hash-partitions reefer truck GPS & PT100 temperature pings by `vehicle_id`, maintains per-partition sequence numbers and `cg-databricks-bronze` consumer-group checkpoints in ADLS Gen2, and writes Event Hubs Capture archives to `bronze/eh_capture/`.
- **Event-Time Watermarking & Dead-Letter Quarantine**: Accepts out-of-order highway blackout telemetry arriving within the **15-minute watermark** (`SHP-5012` 11-min tunnel lag) while quarantining stale SD-card dumps (`> 48h`), broken PT100 sensor spikes (`-299.0 C`, `+145.0 C`), and missing business keys into `silver_quarantine_telemetry`.
- **Point-in-Time SCD Type-2 & Monotonic Lifecycle Guards**: Tracks Cold-Storage Hub capacity/tier upgrades (`HUB-PUN-01` upgrading from `STANDARD_CHILL` 450 pallets to `ULTRA_LOW_PHARMA` 700 pallets) via deterministic surrogate keys (`hub_id@effective_from`), protects `DELIVERED` shipments against stale `DISPATCHED` CDC replays, and reconciles net carrier freight payouts to the paisa.
- **Declarative Azure Bicep + Passwordless RBAC (`infra/main.bicep`)**: Provisions ADLS Gen2, Key Vault, Event Hubs, ADF, and Azure Databricks Premium with System-Assigned Managed Identities (`Storage Blob Data Contributor`, `Key Vault Secrets User`, `Azure Event Hubs Data Receiver`).

---

## Repository Layout

```text
fleetpulse-azure-lakehouse/
├── infra/
│   ├── main.bicep                          # ADLS Gen2, Key Vault, Event Hubs, ADF, Databricks & RBAC
│   ├── parameters.dev.json                 # Environment parameters
│   └── deploy_azure.ps1                    # Azure CLI what-if + deployment + zero-cost cleanup
├── adf/
│   ├── linkedService/                      # Key Vault, Azure SQL, ADLS Gen2, Databricks MSI
│   ├── dataset/                            # Parameterized SQL & ADLS Parquet datasets
│   ├── pipeline/pl_metadata_driven_medallion.json
│   └── trigger/tr_tumbling_15min.json
├── databricks/
│   └── notebooks/
│       ├── 01_unity_catalog_adls_external_location.sql
│       ├── 02_eventhubs_structured_streaming_bronze.py
│       ├── 03_silver_autoloader_scd2_and_excursions.py
│       └── 04_gold_coldchain_sla_and_liquid_clustering.sql
├── databricks.yml                          # Databricks Asset Bundle (DAB) multi-task workflow
├── sql/
│   ├── 00_adf_control_metadata.sql         # ADF watermark config, run logs & EH offset tables
│   ├── 01_bronze_and_silver_ddl.sql        # Medallion Bronze & Silver DDL
│   ├── 02_silver_cdc_and_stream_merge.sql  # SCD2, SCD1, monotonic shipment upsert & 15m watermark
│   └── 03_gold_coldchain_star_and_sla.sql  # Kimball Star Schema, rolling KPIs & carrier ranking
├── src/fleetpulse/
│   ├── azure_local/cloud_fabric.py         # Dual-mode Key Vault, ADLS Gen2 (Azurite/SDK) & Event Hubs
│   ├── ingestion/telemetry_and_erp_generator.py
│   ├── adf_runner/metadata_pipeline.py     # Local Metadata-Driven ADF watermark runner
│   ├── warehouse/engine.py                 # End-to-end batch + stream orchestration & invariant checks
│   ├── spark/streaming_medallion_job.py    # PySpark Structured Streaming watermark & SCD2 job
│   └── cli.py                              # CLI (`run-all`, `verify`, `inspect-adls`)
├── app/dashboard.py                        # Streamlit Cold-Chain & Azure Control Plane UI
├── tests/test_fleetpulse_azure_lakehouse.py
├── docs/
│   ├── architecture_and_cloud_guide.md
│   └── FleetPulse_Azure_Cloud_DE_Hinglish_Masterclass.pdf
└── docker-compose.yml                      # Microsoft Azurite + PostgreSQL 16 + ETL runner
```

---

## Quickstart (Runs Locally in 5 Seconds — Zero Cloud Cost)

```powershell
# 1. Install package and test/UI dependencies
pip install -e ".[dev,ui]"

# 2. Execute Wave 01 + Wave 02 batch & streaming Azure simulation
python -m fleetpulse.cli run-all --clean

# 3. Inspect generated ADLS Gen2 abfss:// containers and Parquet artifacts
python -m fleetpulse.cli inspect-adls

# 4. Run automated test suite
pytest -v

# 5. Launch the Azure Cold-Chain Control Tower UI
streamlit run app/dashboard.py
```

### Run with Official Microsoft Azurite + PostgreSQL 16 (Docker)

```powershell
docker compose up --build
```

---

## Comprehensive Cloud-Zero Hinglish Masterclass Guide

New to Cloud & Azure? Open [`docs/FleetPulse_Azure_Cloud_DE_Hinglish_Masterclass.pdf`](docs/FleetPulse_Azure_Cloud_DE_Hinglish_Masterclass.pdf) for a complete zero-to-production Hinglish textbook covering cloud fundamentals, IAM/RBAC/Managed Identities, ADLS Gen2, Key Vault, Metadata-Driven ADF, Event Hubs, Structured Streaming Watermarks, Unity Catalog, Bicep IaC, line-by-line code walkthroughs, and step-by-step local + Azure Free Account labs.
