# Architecture & Cloud Deployment Guide — FleetPulse Azure Lakehouse

## 1. System Topology (Azure Enterprise + Local Zero-Cost Mode)

```text
+---------------------------+       +-----------------------------------------------+
|  Azure SQL / On-Prem ERP  |       |  Reefer Truck IoT Sensors (GPS + PT100 Temp)  |
|  - cold_storage_hubs_cdc  |       |  - Partitioned by `vehicle_id`                |
|  - carrier_contracts      |       +-----------------------+-----------------------+
|  - erp_shipments_cdc      |                               | AMQP / Kafka TLS 9093
+-------------+-------------+                               v
              | Watermark Lookup + ForEach       +----------------------------------+
              v                                  | Azure Event Hubs                 |
+-----------------------------------------+      | `eh-iot-telemetry` (2 Partitions)|
| Azure Data Factory (Metadata-Driven)    |      | + Capture -> ADLS `bronze/`      |
| `pl_metadata_driven_medallion`          |      | + Consumer Group Checkpointing   |
+-------------+---------------------------+      +------------------+---------------+
              | Managed Identity (`abfss://`)                       |
              v                                                     v
+-----------------------------------------------------------------------------------+
|                Azure Data Lake Storage Gen2 (`stfleetpulsedev`)                   |
|   Hierarchical Namespace (`isHnsEnabled = true`) + Hot/Cool/Archive Tiering       |
|   [ landing/ ]  --->  [ bronze/ ]  --->  [ silver/ ]  --->  [ gold/ ]             |
+----------------------------------------+------------------------------------------+
                                         | Unity Catalog External Locations
                                         v
+-----------------------------------------------------------------------------------+
|  Azure Databricks / PySpark + Medallion Warehouse Engine                          |
|  - Auto Loader (`cloudFiles` + schema evolution on `packaging_type`)              |
|  - Structured Streaming (`withWatermark("event_ts", "15 minutes")`)               |
|  - Silver SCD Type-2 (`dim_hub_scd2`), Monotonic Shipment Merge & Quarantine      |
|  - Gold Kimball Star Schema (`fact_shipment_coldchain_sla`) + Liquid Clustering   |
+----------------------------------------+------------------------------------------+
                                         |
                                         v
+-----------------------------------------------------------------------------------+
|  Serving Layer: Synapse Serverless / PostgreSQL DW / Streamlit Control Tower UI   |
+-----------------------------------------------------------------------------------+
```

## 2. Two Ways to Run

### Mode A: 100% Free Local PC (Offline or with Docker Azurite)

1. **Zero-Dependency Local Run (Python + PyArrow + SQLite)**:
   ```powershell
   python -m venv .venv
   .\.venv\Scripts\Activate.ps1
   pip install -e ".[dev,ui]"
   python -m fleetpulse.cli run-all --clean
   pytest -v
   streamlit run app/dashboard.py
   ```
2. **Microsoft Azurite + PostgreSQL 16 Container Stack**:
   ```powershell
   docker compose up --build
   ```
   `ADLSGen2Client` automatically detects `AZURE_STORAGE_CONNECTION_STRING` pointing to Microsoft's official `azurite` container (`http://azurite:10000/devstoreaccount1`) and executes real Azure Storage SDK Blob/Container API calls while running SQL against PostgreSQL 16.

### Mode B: Real Azure Cloud Subscription (Free Credit / Pay-As-You-Go)

1. Authenticate Azure CLI and deploy `infra/main.bicep`:
   ```powershell
   az login
   ./infra/deploy_azure.ps1 -ResourceGroup "rg-fleetpulse-lakehouse-dev" -Location "centralindia"
   ```
2. Import the `adf/` directory into Azure Data Factory Studio via Git integration and deploy the Databricks workflow with `databricks bundle deploy -t dev`.
3. **Zero-Bill Teardown** when finished experimenting:
   ```powershell
   az group delete --name rg-fleetpulse-lakehouse-dev --yes --no-wait
   ```
