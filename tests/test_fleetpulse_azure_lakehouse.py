"""Comprehensive pytest suite for the FleetPulse Azure Cold-Chain Lakehouse."""

from __future__ import annotations

import json
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from fleetpulse.azure_local.cloud_fabric import ADLSGen2Client, EventHubBroker, KeyVaultClient
from fleetpulse.warehouse.engine import FleetPulseLakehouseEngine


PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="module")
def executed_lakehouse(tmp_path_factory: pytest.TempPathFactory) -> tuple[FleetPulseLakehouseEngine, dict]:
    data_dir = tmp_path_factory.mktemp("fleetpulse_data")
    db_file = data_dir / "warehouse" / "test_fleetpulse.db"
    engine = FleetPulseLakehouseEngine(
        project_root=PROJECT_ROOT,
        data_root=data_dir,
        db_url=f"sqlite:///{db_file.as_posix()}",
    )
    summary = engine.run_all_waves()
    return engine, summary


def test_keyvault_rbac_resolution_and_audit_trail(tmp_path: Path) -> None:
    kv = KeyVaultClient(tmp_path / "cloud")
    secret_val = kv.get_secret("adls-storage-conn-str", caller_identity="mi-adf-fleetpulse-dev")
    assert "AccountName=" in secret_val
    audit_lines = [json.loads(x) for x in kv.audit_file.read_text(encoding="utf-8").splitlines() if x.strip()]
    assert len(audit_lines) >= 1
    assert audit_lines[-1]["caller_managed_identity"] == "mi-adf-fleetpulse-dev"
    assert audit_lines[-1]["result"] == "ALLOW_RBAC_KEYVAULT_SECRETS_USER"


def test_adls_gen2_abfss_upload_download_and_etags(tmp_path: Path) -> None:
    adls = ADLSGen2Client(tmp_path / "cloud", connection_string="LocalEmulator=true;AccountName=stfleetpulsedev;")
    meta = adls.upload_text("landing", "erp/test/sample.jsonl", '{"hello":"azure"}\n')
    assert meta.abfss_uri == "abfss://landing@stfleetpulsedev.dfs.core.windows.net/erp/test/sample.jsonl"
    assert len(meta.etag) == 32
    assert adls.download_text("landing", "erp/test/sample.jsonl") == '{"hello":"azure"}\n'
    assert "erp/test/sample.jsonl" in adls.list_blobs("landing", prefix="erp/")


def test_eventhubs_deterministic_partitioning_and_consumer_group_idempotency(tmp_path: Path) -> None:
    adls = ADLSGen2Client(tmp_path / "cloud", connection_string="LocalEmulator=true;AccountName=stfleetpulsedev;")
    eh = EventHubBroker(tmp_path / "cloud", adls=adls, num_partitions=2)

    events = [
        {"telemetry_id": "T-1", "vehicle_id": "VEH-MH12-901", "event_ts": "2026-06-02T08:00:00Z"},
        {"telemetry_id": "T-2", "vehicle_id": "VEH-MH12-901", "event_ts": "2026-06-02T08:05:00Z"},
        {"telemetry_id": "T-3", "vehicle_id": "VEH-KA01-204", "event_ts": "2026-06-02T08:06:00Z"},
    ]
    eh.publish_batch(events)

    # Identical vehicle_id must always map to the same partition to preserve truck time-order
    assert eh.partition_for_key("VEH-MH12-901") == eh.partition_for_key("VEH-MH12-901")

    batch_1, offsets_1 = eh.read_from_consumer_group("cg-test")
    assert len(batch_1) == 3
    eh.commit_offsets("cg-test", offsets_1)

    # Re-reading without new publishes must return 0 uncommitted messages
    batch_2, _ = eh.read_from_consumer_group("cg-test")
    assert len(batch_2) == 0

    # Event Hubs Capture files must exist in ADLS `bronze/eh_capture/...`
    assert len(adls.list_blobs("bronze", prefix="eh_capture/")) >= 1


def test_adf_metadata_watermark_incremental_copy_and_noop_rerun(
    executed_lakehouse: tuple[FleetPulseLakehouseEngine, dict],
) -> None:
    engine, summary = executed_lakehouse
    assert len(summary["wave_01_adf_activities"]) == 3
    assert all(a["rows_copied"] > 0 for a in summary["wave_01_adf_activities"])
    assert all(a["rows_copied"] > 0 for a in summary["wave_02_adf_activities"])

    # Triggering a 3rd ADF run with zero new upstream rows must result in SUCCEEDED_NOOP (0 rows copied)
    conn = engine.connect_db()
    try:
        noop_results = engine.adf_runner.run_incremental_copy(conn, engine.dialect, wave_label="wave_03_noop")
        assert all(r.rows_copied == 0 and r.status == "SUCCEEDED_NOOP" for r in noop_results)
    finally:
        conn.close()


def test_scd2_pune_hub_upgrade_delete_and_point_in_time_attribution(
    executed_lakehouse: tuple[FleetPulseLakehouseEngine, dict],
) -> None:
    engine, _ = executed_lakehouse
    conn = engine.connect_db()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT cold_chain_tier, pallet_capacity, is_current
            FROM dim_hub_scd2
            WHERE hub_id = 'HUB-PUN-01'
            ORDER BY effective_from ASC
            """
        )
        pune_versions = cur.fetchall()
        assert pune_versions == [
            ("STANDARD_CHILL", 450, 0),
            ("ULTRA_LOW_PHARMA", 700, 1),
        ]

        # Decommissioned Nashik hub (`op = 'D'`) must have is_current = 0 and is_deleted = 1
        cur.execute("SELECT is_current, is_deleted FROM dim_hub_scd2 WHERE hub_id = 'HUB-OLD-07'")
        assert cur.fetchone() == (0, 1)

        # Point-in-Time Star Schema Attribution Check:
        # SHP-5001 (June 2) -> STANDARD_CHILL (450); SHP-6001 (June 5 after 08:00Z) -> ULTRA_LOW_PHARMA (700)
        cur.execute(
            """
            SELECT shipment_id, hub_tier_at_dispatch, hub_capacity_at_dispatch
            FROM fact_shipment_coldchain_sla
            WHERE shipment_id IN ('SHP-5001', 'SHP-6001')
            ORDER BY shipment_id
            """
        )
        assert cur.fetchall() == [
            ("SHP-5001", "STANDARD_CHILL", 450),
            ("SHP-6001", "ULTRA_LOW_PHARMA", 700),
        ]
    finally:
        conn.close()


def test_monotonic_shipment_state_guard_and_schema_evolution(
    executed_lakehouse: tuple[FleetPulseLakehouseEngine, dict],
) -> None:
    engine, _ = executed_lakehouse
    conn = engine.connect_db()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT shipment_status, packaging_type, route_corridor
            FROM silver_shipments
            WHERE shipment_id = 'SHP-5001'
            """
        )
        # Must remain DELIVERED despite stale DISPATCHED replay in Wave 02
        assert cur.fetchone() == ("DELIVERED", "PCM_VIP_BOX", "PUNE-HYD-NH65")

        cur.execute("SELECT packaging_type FROM silver_shipments WHERE shipment_id = 'SHP-5002'")
        assert cur.fetchone() == ("STANDARD_INSULATED_BOX",)
    finally:
        conn.close()


def test_iot_15m_watermark_accepts_tunnel_delay_and_quarantines_faults(
    executed_lakehouse: tuple[FleetPulseLakehouseEngine, dict],
) -> None:
    engine, _ = executed_lakehouse
    conn = engine.connect_db()
    try:
        cur = conn.cursor()
        # TEL-1014 (11.0 min highway blackout lag <= 15.0 min watermark) must be ACCEPTED
        cur.execute("SELECT ingestion_lag_minutes FROM silver_iot_telemetry WHERE telemetry_id = 'TEL-1014'")
        assert cur.fetchone() == (11.0,)

        # Duplicate TEL-1002 must appear exactly once
        cur.execute("SELECT COUNT(*) FROM silver_iot_telemetry WHERE telemetry_id = 'TEL-1002'")
        assert cur.fetchone() == (1,)

        # 4 invalid/late records must be routed to Dead-Letter Quarantine with exact reasons
        cur.execute("SELECT telemetry_id, rejection_reason FROM silver_quarantine_telemetry ORDER BY telemetry_id")
        quarantined = cur.fetchall()
        assert quarantined == [
            ("TEL-BAD-01", "SENSOR_TEMP_OUT_OF_PHYSICAL_RANGE"),
            ("TEL-BAD-02", "LATE_ARRIVAL_EXCEEDED_15M_WATERMARK"),
            ("TEL-BAD-03", "MISSING_BUSINESS_KEY"),
            ("TEL-BAD-04", "SENSOR_TEMP_OUT_OF_PHYSICAL_RANGE"),
        ]
    finally:
        conn.close()


def test_gold_coldchain_sla_settlement_math_and_adls_parquet_exports(
    executed_lakehouse: tuple[FleetPulseLakehouseEngine, dict],
) -> None:
    engine, summary = executed_lakehouse
    conn = engine.connect_db()
    try:
        cur = conn.cursor()
        cur.execute(
            """
            SELECT excursion_ping_count, coldchain_compliance_status, sla_delay_hours,
                   gross_freight_inr, sla_delay_penalty_inr, coldchain_spoilage_claim_inr,
                   net_carrier_payout_inr
            FROM fact_shipment_coldchain_sla
            WHERE shipment_id = 'SHP-5001'
            """
        )
        row = cur.fetchone()
        # SHP-5001: 560 km * 44 INR/km (SCD1 CAR-01 updated rate) = 24,640.0 gross freight
        # Delay: 2.0 hrs * 1,800 INR/hr = 3,600.0 SLA penalty
        # Spoilage claim: 480,000 * 5% * 85% liability = 20,400.0
        # Net carrier payout: 24,640 - 3,600 - 20,400 = 640.0 INR
        assert row == (3, "CRITICAL_SPOILAGE_RISK", 2.0, 24640.0, 3600.0, 20400.0, 640.0)
    finally:
        conn.close()

    # Verify Parquet files materialized in ADLS Gen2 Gold container are readable via PyArrow
    gold_fact_local = (
        engine.adls.local_hns_root / "gold" / "fact_shipment_coldchain_sla" / "part-0000.parquet"
    )
    pq_table = pq.read_table(gold_fact_local)
    assert pq_table.num_rows == 7

    # Validate all ADF JSON templates parse cleanly
    adf_jsons = list((PROJECT_ROOT / "adf").rglob("*.json"))
    assert len(adf_jsons) == 8
    for jf in adf_jsons:
        parsed = json.loads(jf.read_text(encoding="utf-8"))
        assert "name" in parsed and "properties" in parsed
