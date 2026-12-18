"""Metadata-Driven Azure Data Factory (ADF) Pipeline Simulator & Watermark Runner.

Mirrors the exact control-flow of `adf/pipeline/pl_metadata_driven_medallion.json`:
1. `LookupActiveTables`: Queries `adf_ingestion_config` where `is_active = 1`.
2. `ForEachEntity`:
   - Reads upstream source table (`source_entity`), filtering strictly where
     `watermark_column > last_watermark_value` (incremental high-watermark pattern).
   - Writes incremental JSONL + Parquet slices to ADLS Gen2 (`abfss://landing@stfleetpulsedev...`).
   - Executes `usp_update_watermark` logic to advance `last_watermark_value` atomically and
     inserts an audit row into `adf_pipeline_runs`.
"""

from __future__ import annotations

import io
import json
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from fleetpulse.azure_local.cloud_fabric import ADLSGen2Client


@dataclass
class ActivityRunResult:
    pipeline_run_id: str
    entity_name: str
    rows_copied: int
    previous_watermark: str
    new_watermark: str
    landing_abfss_uri: str
    parquet_abfss_uri: str
    status: str


class MetadataDrivenADFRunner:
    """Executes metadata-driven incremental Copy + Stored-Procedure Watermark updates."""

    PIPELINE_NAME = "pl_metadata_driven_medallion"

    def __init__(self, adls: ADLSGen2Client, source_erp_dir: Path) -> None:
        self.adls = adls
        self.source_erp_dir = source_erp_dir

    @staticmethod
    def _rows_to_parquet_bytes(rows: list[dict[str, Any]]) -> bytes:
        table = pa.Table.from_pylist(rows)
        buf = io.BytesIO()
        pq.write_table(table, buf, compression="snappy")
        return buf.getvalue()

    def run_incremental_copy(
        self,
        db_conn: Any,
        dialect: str,
        wave_label: str,
    ) -> list[ActivityRunResult]:
        """Run Lookup -> ForEach -> Copy to ADLS Landing -> Update Watermark."""
        pipeline_run_id = f"adf-run-{wave_label}-{uuid.uuid4().hex[:8]}"
        cur = db_conn.cursor()
        cur.execute(
            """
            SELECT config_id, source_entity, watermark_column, last_watermark_value,
                   adls_container, adls_directory
            FROM adf_ingestion_config
            WHERE is_active = 1
            ORDER BY config_id
            """
        )
        configs = cur.fetchall()
        results: list[ActivityRunResult] = []
        ph = "?" if dialect == "sqlite" else "%s"

        for cfg in configs:
            config_id, entity, wm_col, last_wm, container, directory = cfg
            src_file = self.source_erp_dir / f"{entity}.jsonl"
            all_rows = [
                json.loads(line)
                for line in src_file.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            incremental_rows = [r for r in all_rows if str(r.get(wm_col, "")) > str(last_wm)]
            now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

            if not incremental_rows:
                cur.execute(
                    f"""
                    INSERT INTO adf_pipeline_runs (
                        pipeline_run_id, pipeline_name, source_entity, wave_label,
                        rows_copied, previous_watermark, new_watermark,
                        adls_target_uri, run_status, executed_at
                    ) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})
                    """,
                    (
                        pipeline_run_id,
                        self.PIPELINE_NAME,
                        entity,
                        wave_label,
                        0,
                        last_wm,
                        last_wm,
                        "NO_NEW_ROWS",
                        "SUCCEEDED_NOOP",
                        now_iso,
                    ),
                )
                results.append(
                    ActivityRunResult(
                        pipeline_run_id=pipeline_run_id,
                        entity_name=entity,
                        rows_copied=0,
                        previous_watermark=last_wm,
                        new_watermark=last_wm,
                        landing_abfss_uri="NO_NEW_ROWS",
                        parquet_abfss_uri="NO_NEW_ROWS",
                        status="SUCCEEDED_NOOP",
                    )
                )
                continue

            new_wm = max(str(r[wm_col]) for r in incremental_rows)
            jsonl_blob = f"{directory}/{wave_label}/{entity}.jsonl"
            parquet_blob = f"{directory}/{wave_label}/{entity}.parquet"

            jsonl_text = "\n".join(json.dumps(r, sort_keys=True) for r in incremental_rows) + "\n"
            jsonl_meta = self.adls.upload_text(container=container, blob_path=jsonl_blob, text=jsonl_text)
            pq_meta = self.adls.upload_bytes(
                container=container,
                blob_path=parquet_blob,
                payload=self._rows_to_parquet_bytes(incremental_rows),
            )

            # Stored Procedure equivalent: advance high-watermark only after durable ADLS write
            cur.execute(
                f"""
                UPDATE adf_ingestion_config
                SET last_watermark_value = {ph}, last_updated_at = {ph}
                WHERE config_id = {ph}
                """,
                (new_wm, now_iso, config_id),
            )
            cur.execute(
                f"""
                INSERT INTO adf_pipeline_runs (
                    pipeline_run_id, pipeline_name, source_entity, wave_label,
                    rows_copied, previous_watermark, new_watermark,
                    adls_target_uri, run_status, executed_at
                ) VALUES ({ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph}, {ph})
                """,
                (
                    pipeline_run_id,
                    self.PIPELINE_NAME,
                    entity,
                    wave_label,
                    len(incremental_rows),
                    last_wm,
                    new_wm,
                    pq_meta.abfss_uri,
                    "SUCCEEDED",
                    now_iso,
                ),
            )
            results.append(
                ActivityRunResult(
                    pipeline_run_id=pipeline_run_id,
                    entity_name=entity,
                    rows_copied=len(incremental_rows),
                    previous_watermark=last_wm,
                    new_watermark=new_wm,
                    landing_abfss_uri=jsonl_meta.abfss_uri,
                    parquet_abfss_uri=pq_meta.abfss_uri,
                    status="SUCCEEDED",
                )
            )

        db_conn.commit()
        return results
