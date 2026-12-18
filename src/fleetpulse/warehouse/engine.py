"""End-to-End Azure Lakehouse Orchestration Engine (SQLite / PostgreSQL + ADLS Gen2 + Event Hubs).

Coordinates:
1. Key Vault RBAC secret resolution (`kv-fleetpulse-dev`)
2. Event Hubs partitioned telemetry publishing + Capture (`eh-iot-telemetry`)
3. Metadata-Driven ADF incremental copy (`adf_ingestion_config` -> `abfss://landing@...`)
4. Auto Loader Bronze ingestion + Consumer Group offset-checkpointed streaming (`cg-databricks-bronze`)
5. Silver CDC / SCD Type-2 / Watermark Quarantine + Gold Star Schema SLA settlements
6. Materialization of Silver & Gold Snappy Parquet datasets back to `abfss://silver@...` & `abfss://gold@...`
7. Automated data-contract & financial invariant verification.
"""

from __future__ import annotations

import io
import json
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from fleetpulse.adf_runner.metadata_pipeline import MetadataDrivenADFRunner
from fleetpulse.azure_local.cloud_fabric import (
    ADLSGen2Client,
    EventHubBroker,
    KeyVaultClient,
    sha256_hex,
)
from fleetpulse.ingestion.telemetry_and_erp_generator import (
    append_wave_02_sources,
    generate_wave_01_sources,
)


def parse_iso_utc_epoch(ts_str: str | None) -> int | None:
    if not ts_str:
        return None
    cleaned = ts_str.strip().replace("Z", "+00:00")
    return int(datetime.fromisoformat(cleaned).timestamp())


def split_sql_statements(sql_text: str) -> list[str]:
    statements: list[str] = []
    buf: list[str] = []
    for line in sql_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("--"):
            continue
        buf.append(line)
        if stripped.endswith(";"):
            stmt = "\n".join(buf).strip()
            if stmt.endswith(";"):
                stmt = stmt[:-1].strip()
            if stmt:
                statements.append(stmt)
            buf = []
    tail = "\n".join(buf).strip()
    if tail:
        statements.append(tail)
    return statements


class FleetPulseLakehouseEngine:
    """Executes the full Azure Data Engineering batch + streaming Medallion architecture."""

    CONSUMER_GROUP = "cg-databricks-bronze"

    def __init__(
        self,
        project_root: Path,
        data_root: Path | None = None,
        db_url: str | None = None,
    ) -> None:
        self.project_root = project_root
        self.sql_dir = project_root / "sql"
        self.data_root = data_root or (project_root / "data")
        self.cloud_root = self.data_root / "local_cloud"
        self.source_erp_dir = self.data_root / "source_erp"
        self.warehouse_dir = self.data_root / "warehouse"
        self.warehouse_dir.mkdir(parents=True, exist_ok=True)

        # 1. Resolve connection secrets through Azure Key Vault client (RBAC audited)
        self.keyvault = KeyVaultClient(self.cloud_root)
        adls_conn = self.keyvault.get_secret("adls-storage-conn-str", caller_identity="mi-adf-fleetpulse-dev")
        _ = self.keyvault.get_secret("eventhub-iot-conn-str", caller_identity="mi-databricks-uc-dev")
        resolved_db = db_url or self.keyvault.get_secret("azuresql-erp-conn-str", caller_identity="mi-adf-fleetpulse-dev")

        self.db_url = resolved_db
        self.dialect = "postgres" if self.db_url.startswith("postgresql://") else "sqlite"

        # 2. Initialize ADLS Gen2 + Event Hubs + Metadata-Driven ADF Runner
        self.adls = ADLSGen2Client(self.cloud_root, connection_string=adls_conn)
        self.eventhub = EventHubBroker(self.cloud_root, adls=self.adls)
        self.adf_runner = MetadataDrivenADFRunner(adls=self.adls, source_erp_dir=self.source_erp_dir)

    def connect_db(self) -> Any:
        if self.dialect == "postgres":
            import psycopg

            return psycopg.connect(self.db_url)
        if self.db_url.startswith("sqlite:///"):
            rel_or_abs = self.db_url.replace("sqlite:///", "", 1)
            p = Path(rel_or_abs)
            if not p.is_absolute():
                p = self.project_root / p
        else:
            p = self.warehouse_dir / "fleetpulse_synapse.db"
        p.parent.mkdir(parents=True, exist_ok=True)
        return sqlite3.connect(str(p))

    def execute_sql_file(self, conn: Any, filename: str) -> None:
        sql_text = (self.sql_dir / filename).read_text(encoding="utf-8")
        cur = conn.cursor()
        for stmt in split_sql_statements(sql_text):
            cur.execute(stmt)
        conn.commit()

    def bootstrap_schemas(self, conn: Any) -> None:
        self.execute_sql_file(conn, "00_adf_control_metadata.sql")
        self.execute_sql_file(conn, "01_bronze_and_silver_ddl.sql")

    def _load_adls_landing_to_bronze(self, conn: Any, wave_label: str) -> dict[str, int]:
        """Auto Loader equivalent: ingest incremental landing slices from ADLS Gen2 into Bronze."""
        ph = "?" if self.dialect == "sqlite" else "%s"
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        cur = conn.cursor()
        counts = {"hubs": 0, "carriers": 0, "shipments": 0}

        # 1. Cold Storage Hubs CDC
        hubs_blob = f"erp/cold_storage_hubs_cdc/{wave_label}/cold_storage_hubs_cdc.jsonl"
        if self.adls.exists("landing", hubs_blob):
            uri = self.adls.abfss_uri("landing", hubs_blob)
            lines = [ln for ln in self.adls.download_text("landing", hubs_blob).splitlines() if ln.strip()]
            rows_for_parquet: list[dict[str, Any]] = []
            for ln in lines:
                r = json.loads(ln)
                rhash = sha256_hex(f"{r['hub_id']}|{r['op']}|{r['updated_at']}|{r['cold_chain_tier']}|{r['pallet_capacity']}")
                cur.execute(
                    f"""
                    INSERT INTO bronze_hubs_cdc (
                        record_hash, hub_id, hub_name, region, city,
                        cold_chain_tier, pallet_capacity, op, updated_at,
                        wave_label, source_abfss_uri, ingested_at
                    ) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})
                    ON CONFLICT (record_hash) DO NOTHING
                    """,
                    (
                        rhash,
                        r["hub_id"],
                        r["hub_name"],
                        r["region"],
                        r["city"],
                        r["cold_chain_tier"],
                        int(r["pallet_capacity"]),
                        r["op"],
                        r["updated_at"],
                        wave_label,
                        uri,
                        now_iso,
                    ),
                )
                rows_for_parquet.append({**r, "record_hash": rhash, "source_abfss_uri": uri})
                counts["hubs"] += 1
            if rows_for_parquet:
                self._upload_parquet("bronze", f"erp/hubs_cdc/{wave_label}/part-0000.parquet", rows_for_parquet)

        # 2. Carrier Contracts
        car_blob = f"erp/carrier_contracts/{wave_label}/carrier_contracts.jsonl"
        if self.adls.exists("landing", car_blob):
            uri = self.adls.abfss_uri("landing", car_blob)
            lines = [ln for ln in self.adls.download_text("landing", car_blob).splitlines() if ln.strip()]
            rows_for_parquet = []
            for ln in lines:
                r = json.loads(ln)
                rhash = sha256_hex(f"{r['carrier_id']}|{r['updated_at']}|{r['rate_per_km_inr']}")
                cur.execute(
                    f"""
                    INSERT INTO bronze_carrier_contracts (
                        record_hash, carrier_id, carrier_name, fleet_tier,
                        rate_per_km_inr, sla_penalty_per_hr_inr, spoilage_liability_pct,
                        updated_at, wave_label, source_abfss_uri, ingested_at
                    ) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})
                    ON CONFLICT (record_hash) DO NOTHING
                    """,
                    (
                        rhash,
                        r["carrier_id"],
                        r["carrier_name"],
                        r["fleet_tier"],
                        float(r["rate_per_km_inr"]),
                        float(r["sla_penalty_per_hr_inr"]),
                        float(r["spoilage_liability_pct"]),
                        r["updated_at"],
                        wave_label,
                        uri,
                        now_iso,
                    ),
                )
                rows_for_parquet.append({**r, "record_hash": rhash, "source_abfss_uri": uri})
                counts["carriers"] += 1
            if rows_for_parquet:
                self._upload_parquet("bronze", f"erp/carrier_contracts/{wave_label}/part-0000.parquet", rows_for_parquet)

        # 3. ERP Shipments CDC (supports schema evolution in wave_02)
        shp_blob = f"erp/erp_shipments_cdc/{wave_label}/erp_shipments_cdc.jsonl"
        if self.adls.exists("landing", shp_blob):
            uri = self.adls.abfss_uri("landing", shp_blob)
            lines = [ln for ln in self.adls.download_text("landing", shp_blob).splitlines() if ln.strip()]
            rows_for_parquet = []
            for ln in lines:
                r = json.loads(ln)
                rhash = sha256_hex(f"{r['shipment_id']}|{r['shipment_status']}|{r['updated_at']}")
                disp_ep = parse_iso_utc_epoch(r["dispatch_ts"]) or 0
                prom_ep = parse_iso_utc_epoch(r["promised_delivery_ts"]) or 0
                deliv_ep = parse_iso_utc_epoch(r.get("delivered_ts"))
                cur.execute(
                    f"""
                    INSERT INTO bronze_shipments_cdc (
                        record_hash, shipment_id, origin_hub_id, destination_city,
                        carrier_id, vehicle_id, cargo_category, cargo_value_inr,
                        route_distance_km, min_temp_c, max_temp_c, shipment_status,
                        dispatch_ts, promised_delivery_ts, delivered_ts,
                        dispatch_epoch_sec, promised_epoch_sec, delivered_epoch_sec,
                        packaging_type, route_corridor, updated_at,
                        wave_label, source_abfss_uri, ingested_at
                    ) VALUES (
                        {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph},
                        {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph},
                        {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}
                    )
                    ON CONFLICT (record_hash) DO NOTHING
                    """,
                    (
                        rhash,
                        r["shipment_id"],
                        r["origin_hub_id"],
                        r["destination_city"],
                        r["carrier_id"],
                        r["vehicle_id"],
                        r["cargo_category"],
                        float(r["cargo_value_inr"]),
                        float(r["route_distance_km"]),
                        float(r["min_temp_c"]),
                        float(r["max_temp_c"]),
                        r["shipment_status"],
                        r["dispatch_ts"],
                        r["promised_delivery_ts"],
                        r.get("delivered_ts"),
                        disp_ep,
                        prom_ep,
                        deliv_ep,
                        r.get("packaging_type"),
                        r.get("route_corridor"),
                        r["updated_at"],
                        wave_label,
                        uri,
                        now_iso,
                    ),
                )
                rows_for_parquet.append({**r, "record_hash": rhash, "source_abfss_uri": uri})
                counts["shipments"] += 1
            if rows_for_parquet:
                self._upload_parquet("bronze", f"erp/shipments_cdc/{wave_label}/part-0000.parquet", rows_for_parquet)

        conn.commit()
        return counts

    def consume_eventhub_stream_to_bronze(self, conn: Any) -> int:
        """Consume uncommitted Event Hubs envelopes via consumer group and advance ADLS checkpoints."""
        envelopes, new_offsets = self.eventhub.read_from_consumer_group(self.CONSUMER_GROUP)
        if not envelopes:
            return 0

        ph = "?" if self.dialect == "sqlite" else "%s"
        now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        cur = conn.cursor()

        for env in envelopes:
            body = env["body"]
            sys_props = env["system_properties"]
            pid = int(sys_props["partition_id"])
            seq_no = int(sys_props["x-opt-sequence-number"])
            byte_off = int(sys_props["x-opt-offset"])
            eh_key = f"p{pid}:seq{seq_no}"

            ev_epoch = parse_iso_utc_epoch(body["event_ts"]) or 0
            enq_epoch = parse_iso_utc_epoch(body["enqueued_ts"]) or 0

            cur.execute(
                f"""
                INSERT INTO bronze_iot_telemetry (
                    eh_event_key, telemetry_id, shipment_id, vehicle_id,
                    reefer_temp_c, ambient_temp_c, door_open, battery_pct, speed_kmph,
                    event_ts, enqueued_ts, event_epoch_sec, enqueued_epoch_sec,
                    eh_partition_id, eh_sequence_number, eh_offset, ingested_at
                ) VALUES (
                    {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph},
                    {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}
                )
                ON CONFLICT (eh_event_key) DO NOTHING
                """,
                (
                    eh_key,
                    str(body["telemetry_id"]),
                    str(body.get("shipment_id") or ""),
                    str(body.get("vehicle_id") or ""),
                    float(body["reefer_temp_c"]),
                    float(body["ambient_temp_c"]),
                    1 if body.get("door_open") else 0,
                    float(body["battery_pct"]),
                    float(body["speed_kmph"]),
                    str(body["event_ts"]),
                    str(body["enqueued_ts"]),
                    ev_epoch,
                    enq_epoch,
                    pid,
                    seq_no,
                    byte_off,
                    now_iso,
                ),
            )

        # Commit offsets only after durable Bronze write (at-least-once + idempotent sink = exactly-once)
        self.eventhub.commit_offsets(self.CONSUMER_GROUP, new_offsets)
        for pid_str, seq_val in new_offsets.items():
            cur.execute(
                f"""
                INSERT INTO eh_consumer_checkpoints (
                    eventhub_name, consumer_group, partition_id, committed_seq_no, updated_at
                ) VALUES ({ph}, {ph}, {ph}, {ph}, {ph})
                ON CONFLICT (eventhub_name, consumer_group, partition_id) DO UPDATE SET
                    committed_seq_no = excluded.committed_seq_no,
                    updated_at       = excluded.updated_at
                """,
                (self.eventhub.hub_name, self.CONSUMER_GROUP, int(pid_str), int(seq_val), now_iso),
            )

        conn.commit()
        return len(envelopes)

    def _upload_parquet(self, container: str, blob_path: str, rows: list[dict[str, Any]]) -> str:
        table = pa.Table.from_pylist(rows)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        meta = self.adls.upload_bytes(container=container, blob_path=blob_path, payload=buf.getvalue())
        return meta.abfss_uri

    def _export_table_to_adls_parquet(self, conn: Any, table_name: str, container: str, blob_path: str) -> str:
        cur = conn.cursor()
        cur.execute(f"SELECT * FROM {table_name}")
        cols = [desc[0] for desc in cur.description]
        fetched = cur.fetchall()
        rows = [dict(zip(cols, r)) for r in fetched]
        return self._upload_parquet(container=container, blob_path=blob_path, rows=rows)

    def materialize_medallion_to_adls(self, conn: Any) -> dict[str, str]:
        """Publish conformed Silver & Gold tables as Snappy Parquet into ADLS Gen2."""
        exports = {
            "silver_dim_hub_scd2": self._export_table_to_adls_parquet(
                conn, "dim_hub_scd2", "silver", "dim_hub_scd2/part-0000.parquet"
            ),
            "silver_shipments": self._export_table_to_adls_parquet(
                conn, "silver_shipments", "silver", "silver_shipments/part-0000.parquet"
            ),
            "silver_iot_telemetry": self._export_table_to_adls_parquet(
                conn, "silver_iot_telemetry", "silver", "silver_iot_telemetry/part-0000.parquet"
            ),
            "silver_quarantine_telemetry": self._export_table_to_adls_parquet(
                conn, "silver_quarantine_telemetry", "silver", "quarantine_telemetry/part-0000.parquet"
            ),
            "gold_fact_shipment_coldchain_sla": self._export_table_to_adls_parquet(
                conn, "fact_shipment_coldchain_sla", "gold", "fact_shipment_coldchain_sla/part-0000.parquet"
            ),
            "gold_hub_daily_coldchain_kpis": self._export_table_to_adls_parquet(
                conn, "gold_hub_daily_coldchain_kpis", "gold", "gold_hub_daily_coldchain_kpis/part-0000.parquet"
            ),
            "gold_carrier_sla_scorecard": self._export_table_to_adls_parquet(
                conn, "gold_carrier_sla_scorecard", "gold", "gold_carrier_sla_scorecard/part-0000.parquet"
            ),
        }
        return exports

    def verify_lakehouse_invariants(self, conn: Any) -> dict[str, Any]:
        """Assert data contracts, SCD2 point-in-time joins, watermark rules, and SLA settlement math."""
        cur = conn.cursor()

        # 1. Exact net payout reconciliation across every Gold fact row
        cur.execute(
            """
            SELECT COUNT(*) FROM fact_shipment_coldchain_sla
            WHERE ABS(
                (gross_freight_inr - sla_delay_penalty_inr - coldchain_spoilage_claim_inr)
                - net_carrier_payout_inr
            ) > 0.01
            """
        )
        payout_mismatches = int(cur.fetchone()[0])
        if payout_mismatches != 0:
            raise AssertionError(f"Financial SLA settlement invariant violated on {payout_mismatches} rows")

        # 2. Verify SCD Type-2 active hub uniqueness (at most 1 `is_current = 1` per `hub_id`)
        cur.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT hub_id FROM dim_hub_scd2
                WHERE is_current = 1
                GROUP BY hub_id HAVING COUNT(*) > 1
            ) dup_scd2
            """
        )
        if int(cur.fetchone()[0]) != 0:
            raise AssertionError("SCD Type-2 invariant failed: multiple current versions found for a hub")

        # 3. Verify no out-of-range or >15 min late packet leaked into `silver_iot_telemetry`
        cur.execute(
            """
            SELECT COUNT(*) FROM silver_iot_telemetry
            WHERE reefer_temp_c < -80.0 OR reefer_temp_c > 65.0 OR ingestion_lag_minutes > 15.0
            """
        )
        if int(cur.fetchone()[0]) != 0:
            raise AssertionError("Silver IoT watermark/sensor quality gate leaked invalid telemetry")

        # Collect summary metrics
        cur.execute("SELECT COUNT(*) FROM fact_shipment_coldchain_sla")
        total_shipments = int(cur.fetchone()[0])

        cur.execute("SELECT COUNT(*) FROM silver_iot_telemetry")
        valid_telemetry = int(cur.fetchone()[0])

        cur.execute("SELECT COUNT(*) FROM silver_quarantine_telemetry")
        quarantined_telemetry = int(cur.fetchone()[0])

        cur.execute("SELECT ROUND(SUM(cargo_value_inr), 2), ROUND(SUM(net_carrier_payout_inr), 2) FROM fact_shipment_coldchain_sla")
        cargo_total, payout_total = cur.fetchone()

        return {
            "total_shipments_gold": total_shipments,
            "valid_iot_telemetry_silver": valid_telemetry,
            "quarantined_iot_telemetry": quarantined_telemetry,
            "total_cargo_value_inr": float(cargo_total or 0.0),
            "total_net_carrier_payout_inr": float(payout_total or 0.0),
            "adls_backend": self.adls.backend_name,
            "adls_gold_blobs": self.adls.list_blobs("gold"),
        }

    def run_all_waves(self) -> dict[str, Any]:
        """Execute full two-wave Azure Batch + Streaming Medallion simulation end-to-end."""
        conn = self.connect_db()
        try:
            self.bootstrap_schemas(conn)

            # ---------------- WAVE 01 ----------------
            w1 = generate_wave_01_sources(self.source_erp_dir)
            eh_w1_counts = self.eventhub.publish_batch(w1["telemetry_events"])
            adf_w1 = self.adf_runner.run_incremental_copy(conn, self.dialect, wave_label="wave_01")
            self._load_adls_landing_to_bronze(conn, wave_label="wave_01")
            eh_consumed_w1 = self.consume_eventhub_stream_to_bronze(conn)
            self.execute_sql_file(conn, "02_silver_cdc_and_stream_merge.sql")
            self.execute_sql_file(conn, "03_gold_coldchain_star_and_sla.sql")

            # ---------------- WAVE 02 ----------------
            w2 = append_wave_02_sources(self.source_erp_dir)
            eh_w2_counts = self.eventhub.publish_batch(w2["telemetry_events"])
            adf_w2 = self.adf_runner.run_incremental_copy(conn, self.dialect, wave_label="wave_02")
            self._load_adls_landing_to_bronze(conn, wave_label="wave_02")
            eh_consumed_w2 = self.consume_eventhub_stream_to_bronze(conn)
            self.execute_sql_file(conn, "02_silver_cdc_and_stream_merge.sql")
            self.execute_sql_file(conn, "03_gold_coldchain_star_and_sla.sql")

            parquet_uris = self.materialize_medallion_to_adls(conn)
            verification = self.verify_lakehouse_invariants(conn)

            return {
                "wave_01_adf_activities": [r.__dict__ for r in adf_w1],
                "wave_02_adf_activities": [r.__dict__ for r in adf_w2],
                "eventhub_partition_publishes_w1": eh_w1_counts,
                "eventhub_partition_publishes_w2": eh_w2_counts,
                "eventhub_consumed_w1": eh_consumed_w1,
                "eventhub_consumed_w2": eh_consumed_w2,
                "adls_parquet_exports": parquet_uris,
                "verification": verification,
            }
        finally:
            conn.close()
