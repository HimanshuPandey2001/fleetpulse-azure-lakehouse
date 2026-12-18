"""Streamlit Azure Cold-Chain Control Tower UI.

Visualizes:
- Gold Kimball Star Schema (`fact_shipment_coldchain_sla`, `gold_carrier_sla_scorecard`, `gold_hub_daily_coldchain_kpis`)
- Azure Control Plane (`abfss://` ADLS Gen2 container browser, ADF metadata watermarks & runs,
  Event Hubs partition consumer checkpoints, Key Vault RBAC audit logs)
- SCD Type-2 Hub history & IoT Dead-Letter Quarantine (`silver_quarantine_telemetry`)
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[1]
SRC_DIR = PROJECT_ROOT / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from fleetpulse.warehouse.engine import FleetPulseLakehouseEngine  # noqa: E402


st.set_page_config(
    page_title="FleetPulse | Azure Cold-Chain Lakehouse",
    layout="wide",
)

st.title("FleetPulse — Azure Cold-Chain Logistics & IoT Lakehouse")
st.caption(
    "Architecture: ADLS Gen2 (`abfss://`) + Metadata-Driven Azure Data Factory + "
    "Azure Event Hubs Streaming + Key Vault RBAC + Medallion Serving Layer"
)

engine = FleetPulseLakehouseEngine(project_root=PROJECT_ROOT)
db_file = PROJECT_ROOT / "data" / "warehouse" / "fleetpulse_synapse.db"

if engine.dialect == "sqlite" and not db_file.exists():
    with st.spinner("Bootstrapping local Azure Lakehouse simulation (Wave 01 + Wave 02)..."):
        engine.run_all_waves()

if st.sidebar.button("Re-Run End-to-End Azure Pipeline"):
    engine.run_all_waves()
    st.rerun()

conn = engine.connect_db()
try:
    fact_df = pd.read_sql_query("SELECT * FROM fact_shipment_coldchain_sla ORDER BY shipment_id", conn)
    carrier_df = pd.read_sql_query("SELECT * FROM gold_carrier_sla_scorecard ORDER BY reliability_rank", conn)
    hub_kpi_df = pd.read_sql_query("SELECT * FROM gold_hub_daily_coldchain_kpis ORDER BY dispatch_date", conn)
    scd2_df = pd.read_sql_query("SELECT * FROM dim_hub_scd2 ORDER BY hub_id, effective_from", conn)
    quar_df = pd.read_sql_query("SELECT * FROM silver_quarantine_telemetry ORDER BY telemetry_id", conn)
    adf_cfg_df = pd.read_sql_query("SELECT * FROM adf_ingestion_config ORDER BY config_id", conn)
    adf_runs_df = pd.read_sql_query("SELECT * FROM adf_pipeline_runs ORDER BY executed_at, source_entity", conn)
    eh_ckpt_df = pd.read_sql_query("SELECT * FROM eh_consumer_checkpoints ORDER BY partition_id", conn)
finally:
    conn.close()

# Top-Level Executive KPIs
c1, c2, c3, c4, c5 = st.columns(5)
c1.metric("Cargo Value Protected", f"INR {fact_df['cargo_value_inr'].sum():,.0f}")
c2.metric("Net Carrier Payout", f"INR {fact_df['net_carrier_payout_inr'].sum():,.0f}")
c3.metric(
    "SLA & Spoilage Deductions",
    f"INR {(fact_df['sla_delay_penalty_inr'] + fact_df['coldchain_spoilage_claim_inr']).sum():,.0f}",
)
c4.metric("Excursion Shipments", int((fact_df["excursion_ping_count"] > 0).sum()))
c5.metric("Quarantined IoT Packets", len(quar_df))

tab_gold, tab_azure, tab_scd2 = st.tabs(
    [
        "Gold Cold-Chain & SLA Analytics",
        "Azure Control Plane (ADLS / ADF / Event Hubs / Key Vault)",
        "SCD Type-2 Hubs & IoT Dead-Letter Quarantine",
    ]
)

with tab_gold:
    left, right = st.columns(2)
    with left:
        fig_temp = px.bar(
            fact_df,
            x="shipment_id",
            y=["min_observed_temp_c", "avg_observed_temp_c", "max_observed_temp_c"],
            barmode="group",
            title="Observed Reefer Temperatures (C) by Shipment",
        )
        st.plotly_chart(fig_temp, use_container_width=True)
    with right:
        fig_fin = px.bar(
            fact_df,
            x="shipment_id",
            y=["net_carrier_payout_inr", "sla_delay_penalty_inr", "coldchain_spoilage_claim_inr"],
            title="Carrier Freight Settlement vs Cold-Chain & SLA Deductions (INR)",
        )
        st.plotly_chart(fig_fin, use_container_width=True)

    st.subheader("Gold Star Schema: `fact_shipment_coldchain_sla`")
    st.dataframe(fact_df, use_container_width=True)

    st.subheader("Carrier SLA & Cold-Chain Scorecard (`DENSE_RANK`)")
    st.dataframe(carrier_df, use_container_width=True)

with tab_azure:
    st.subheader("ADLS Gen2 Hierarchical Namespace (`abfss://` Container Explorer)")
    selected_container = st.selectbox("Select ADLS Gen2 Container", list(engine.adls.CONTAINERS), index=3)
    blobs = engine.adls.list_blobs(selected_container)
    st.dataframe(
        pd.DataFrame(
            [{"container": selected_container, "abfss_uri": engine.adls.abfss_uri(selected_container, b)} for b in blobs]
        ),
        use_container_width=True,
    )

    col_a, col_b = st.columns(2)
    with col_a:
        st.subheader("ADF Watermark Control Table (`adf_ingestion_config`)")
        st.dataframe(adf_cfg_df, use_container_width=True)
    with col_b:
        st.subheader("Event Hubs Consumer Group Offsets (`cg-databricks-bronze`)")
        st.dataframe(eh_ckpt_df, use_container_width=True)

    st.subheader("ADF Pipeline Execution History (`pl_metadata_driven_medallion`)")
    st.dataframe(adf_runs_df, use_container_width=True)

    audit_path = engine.keyvault.audit_file
    if audit_path.exists():
        st.subheader("Azure Key Vault RBAC Secret Access Audit (`kv-fleetpulse-dev`)")
        audit_rows = [json.loads(line) for line in audit_path.read_text(encoding="utf-8").splitlines() if line.strip()]
        st.dataframe(pd.DataFrame(audit_rows[-12:]), use_container_width=True)

with tab_scd2:
    st.subheader("Silver `dim_hub_scd2` (Point-in-Time Cold-Storage Hub History)")
    st.dataframe(scd2_df, use_container_width=True)

    st.subheader("Silver `silver_quarantine_telemetry` (Sensor Faults & >15m Late Packets)")
    st.dataframe(quar_df, use_container_width=True)
