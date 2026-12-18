"""Deterministic Cold-Chain Pharma & Quick-Commerce ERP + IoT Telemetry Generator.

Produces two realistic waves (`wave_01` and `wave_02`) simulating:
1. On-premise / Azure SQL ERP tables (`cold_storage_hubs_cdc`, `carrier_contracts`, `erp_shipments_cdc`)
   staged as source extracts before Azure Data Factory (ADF) incremental watermark ingestion.
2. Real-time Reefer Truck GPS & Temperature IoT packets published to Azure Event Hubs (`eh-iot-telemetry`),
   exercising:
   - Cold-chain thermal excursions (`SHP-5001` insulin spiking to `11.4 C` above `8.0 C` limit)
   - Highway cellular blackout late-arriving data (`11 min` delay within `15 min` watermark -> accepted)
   - Stale SD-card replay (`> 48 hr` delay beyond watermark -> quarantined)
   - Broken PT100 probe faults (`-299.0 C` and `+145.0 C` -> quarantined)
   - Duplicate IoT packet replay (`TEL-1002`) and schema evolution in `wave_02`.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any


def _write_jsonl(path: Path, rows: list[dict[str, Any]]) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    text = "\n".join(json.dumps(r, sort_keys=True) for r in rows) + "\n"
    path.write_text(text, encoding="utf-8")
    return path


def generate_wave_01_sources(source_erp_dir: Path) -> dict[str, Any]:
    """Generate Wave 01 baseline ERP source tables + Wave 01 IoT telemetry stream."""
    hubs_w1 = [
        {
            "hub_id": "HUB-PUN-01",
            "hub_name": "Pune Chakan Cold Depot",
            "region": "WEST",
            "city": "Pune",
            "cold_chain_tier": "STANDARD_CHILL",
            "pallet_capacity": 450,
            "op": "I",
            "updated_at": "2026-06-01T00:00:00Z",
        },
        {
            "hub_id": "HUB-BLR-01",
            "hub_name": "Bengaluru Hoskote Pharma Hub",
            "region": "SOUTH",
            "city": "Bengaluru",
            "cold_chain_tier": "ULTRA_LOW_PHARMA",
            "pallet_capacity": 800,
            "op": "I",
            "updated_at": "2026-06-01T00:00:00Z",
        },
        {
            "hub_id": "HUB-DEL-01",
            "hub_name": "Gurugram Bilaspur Cold Hub",
            "region": "NORTH",
            "city": "Gurugram",
            "cold_chain_tier": "FROZEN_LOGISTICS",
            "pallet_capacity": 620,
            "op": "I",
            "updated_at": "2026-06-01T00:00:00Z",
        },
        {
            "hub_id": "HUB-HYD-01",
            "hub_name": "Hyderabad Genome Valley Hub",
            "region": "SOUTH",
            "city": "Hyderabad",
            "cold_chain_tier": "ULTRA_LOW_PHARMA",
            "pallet_capacity": 900,
            "op": "I",
            "updated_at": "2026-06-01T00:00:00Z",
        },
        {
            "hub_id": "HUB-OLD-07",
            "hub_name": "Nashik Legacy Annex",
            "region": "WEST",
            "city": "Nashik",
            "cold_chain_tier": "AMBIENT_BUFFER",
            "pallet_capacity": 180,
            "op": "I",
            "updated_at": "2026-06-01T00:00:00Z",
        },
    ]

    carriers_w1 = [
        {
            "carrier_id": "CAR-01",
            "carrier_name": "SnowLine Express Logistics",
            "fleet_tier": "PHARMA_CERTIFIED",
            "rate_per_km_inr": 42.0,
            "sla_penalty_per_hr_inr": 1500.0,
            "spoilage_liability_pct": 80.0,
            "updated_at": "2026-06-01T00:00:00Z",
        },
        {
            "carrier_id": "CAR-02",
            "carrier_name": "PolarRoute Cold Freight",
            "fleet_tier": "RETAIL_COLD",
            "rate_per_km_inr": 38.5,
            "sla_penalty_per_hr_inr": 1200.0,
            "spoilage_liability_pct": 70.0,
            "updated_at": "2026-06-01T00:00:00Z",
        },
        {
            "carrier_id": "CAR-03",
            "carrier_name": "Deccan Cryo Haulers",
            "fleet_tier": "CRYO_SPECIALIST",
            "rate_per_km_inr": 46.0,
            "sla_penalty_per_hr_inr": 2000.0,
            "spoilage_liability_pct": 90.0,
            "updated_at": "2026-06-01T00:00:00Z",
        },
    ]

    shipments_w1 = [
        {
            "shipment_id": "SHP-5001",
            "origin_hub_id": "HUB-PUN-01",
            "destination_city": "Hyderabad",
            "carrier_id": "CAR-01",
            "vehicle_id": "VEH-MH12-901",
            "cargo_category": "PHARMA_BIOLOGICS",
            "cargo_value_inr": 480000.0,
            "route_distance_km": 560.0,
            "min_temp_c": 2.0,
            "max_temp_c": 8.0,
            "shipment_status": "IN_TRANSIT",
            "dispatch_ts": "2026-06-02T06:00:00Z",
            "promised_delivery_ts": "2026-06-02T18:00:00Z",
            "delivered_ts": None,
            "updated_at": "2026-06-02T07:00:00Z",
        },
        {
            "shipment_id": "SHP-5002",
            "origin_hub_id": "HUB-BLR-01",
            "destination_city": "Chennai",
            "carrier_id": "CAR-03",
            "vehicle_id": "VEH-KA01-204",
            "cargo_category": "PHARMA_ULTRA_COLD",
            "cargo_value_inr": 920000.0,
            "route_distance_km": 350.0,
            "min_temp_c": -25.0,
            "max_temp_c": -15.0,
            "shipment_status": "DELIVERED",
            "dispatch_ts": "2026-06-02T08:00:00Z",
            "promised_delivery_ts": "2026-06-02T16:00:00Z",
            "delivered_ts": "2026-06-02T15:30:00Z",
            "updated_at": "2026-06-02T15:35:00Z",
        },
        {
            "shipment_id": "SHP-5003",
            "origin_hub_id": "HUB-DEL-01",
            "destination_city": "Jaipur",
            "carrier_id": "CAR-02",
            "vehicle_id": "VEH-HR55-410",
            "cargo_category": "DAIRY_CHILLED",
            "cargo_value_inr": 165000.0,
            "route_distance_km": 280.0,
            "min_temp_c": 1.0,
            "max_temp_c": 6.0,
            "shipment_status": "DELIVERED",
            "dispatch_ts": "2026-06-03T05:00:00Z",
            "promised_delivery_ts": "2026-06-03T12:00:00Z",
            "delivered_ts": "2026-06-03T15:00:00Z",
            "updated_at": "2026-06-03T15:05:00Z",
        },
        {
            "shipment_id": "SHP-5004",
            "origin_hub_id": "HUB-HYD-01",
            "destination_city": "Bengaluru",
            "carrier_id": "CAR-03",
            "vehicle_id": "VEH-TS09-778",
            "cargo_category": "PHARMA_BIOLOGICS",
            "cargo_value_inr": 750000.0,
            "route_distance_km": 610.0,
            "min_temp_c": 2.0,
            "max_temp_c": 8.0,
            "shipment_status": "DELIVERED",
            "dispatch_ts": "2026-06-03T09:00:00Z",
            "promised_delivery_ts": "2026-06-03T22:00:00Z",
            "delivered_ts": "2026-06-03T21:15:00Z",
            "updated_at": "2026-06-03T21:20:00Z",
        },
        {
            "shipment_id": "SHP-5012",
            "origin_hub_id": "HUB-BLR-01",
            "destination_city": "Mangaluru",
            "carrier_id": "CAR-01",
            "vehicle_id": "VEH-KA01-204",
            "cargo_category": "PHARMA_BIOLOGICS",
            "cargo_value_inr": 540000.0,
            "route_distance_km": 420.0,
            "min_temp_c": 2.0,
            "max_temp_c": 6.0,
            "shipment_status": "DELIVERED",
            "dispatch_ts": "2026-06-04T07:00:00Z",
            "promised_delivery_ts": "2026-06-04T16:00:00Z",
            "delivered_ts": "2026-06-04T15:45:00Z",
            "updated_at": "2026-06-04T15:50:00Z",
        },
    ]

    telemetry_w1 = [
        # SHP-5001: Insulin shipment starts healthy, then suffers 3 excursion pings (> 8.0 C)
        {
            "telemetry_id": "TEL-1001",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 4.6,
            "ambient_temp_c": 36.2,
            "door_open": False,
            "battery_pct": 96.0,
            "speed_kmph": 64.0,
            "event_ts": "2026-06-02T08:00:00Z",
            "enqueued_ts": "2026-06-02T08:00:04Z",
        },
        {
            "telemetry_id": "TEL-1002",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 5.1,
            "ambient_temp_c": 37.5,
            "door_open": False,
            "battery_pct": 93.0,
            "speed_kmph": 68.0,
            "event_ts": "2026-06-02T09:30:00Z",
            "enqueued_ts": "2026-06-02T09:30:03Z",
        },
        # Exact duplicate packet from cellular retry (must be deduplicated in Silver)
        {
            "telemetry_id": "TEL-1002",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 5.1,
            "ambient_temp_c": 37.5,
            "door_open": False,
            "battery_pct": 93.0,
            "speed_kmph": 68.0,
            "event_ts": "2026-06-02T09:30:00Z",
            "enqueued_ts": "2026-06-02T09:30:09Z",
        },
        {
            "telemetry_id": "TEL-1003",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 9.6,
            "ambient_temp_c": 39.8,
            "door_open": True,
            "battery_pct": 88.0,
            "speed_kmph": 0.0,
            "event_ts": "2026-06-02T11:15:00Z",
            "enqueued_ts": "2026-06-02T11:15:05Z",
        },
        {
            "telemetry_id": "TEL-1004",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 11.4,
            "ambient_temp_c": 40.4,
            "door_open": True,
            "battery_pct": 86.0,
            "speed_kmph": 12.0,
            "event_ts": "2026-06-02T11:30:00Z",
            "enqueued_ts": "2026-06-02T11:30:04Z",
        },
        {
            "telemetry_id": "TEL-1005",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 10.8,
            "ambient_temp_c": 39.9,
            "door_open": False,
            "battery_pct": 84.0,
            "speed_kmph": 58.0,
            "event_ts": "2026-06-02T11:45:00Z",
            "enqueued_ts": "2026-06-02T11:45:03Z",
        },
        {
            "telemetry_id": "TEL-1006",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 5.4,
            "ambient_temp_c": 36.8,
            "door_open": False,
            "battery_pct": 79.0,
            "speed_kmph": 66.0,
            "event_ts": "2026-06-02T14:00:00Z",
            "enqueued_ts": "2026-06-02T14:00:02Z",
        },
        # SHP-5002: Ultra-cold mRNA vaccine (-25 C .. -15 C), 100% compliant
        {
            "telemetry_id": "TEL-1007",
            "shipment_id": "SHP-5002",
            "vehicle_id": "VEH-KA01-204",
            "reefer_temp_c": -19.8,
            "ambient_temp_c": 31.0,
            "door_open": False,
            "battery_pct": 98.0,
            "speed_kmph": 62.0,
            "event_ts": "2026-06-02T09:00:00Z",
            "enqueued_ts": "2026-06-02T09:00:03Z",
        },
        {
            "telemetry_id": "TEL-1008",
            "shipment_id": "SHP-5002",
            "vehicle_id": "VEH-KA01-204",
            "reefer_temp_c": -19.1,
            "ambient_temp_c": 33.4,
            "door_open": False,
            "battery_pct": 92.0,
            "speed_kmph": 65.0,
            "event_ts": "2026-06-02T12:30:00Z",
            "enqueued_ts": "2026-06-02T12:30:04Z",
        },
        # SHP-5003: Dairy shipment (1 C .. 6 C), 1 mild excursion (7.1 C)
        {
            "telemetry_id": "TEL-1009",
            "shipment_id": "SHP-5003",
            "vehicle_id": "VEH-HR55-410",
            "reefer_temp_c": 4.2,
            "ambient_temp_c": 41.0,
            "door_open": False,
            "battery_pct": 94.0,
            "speed_kmph": 55.0,
            "event_ts": "2026-06-03T07:00:00Z",
            "enqueued_ts": "2026-06-03T07:00:03Z",
        },
        {
            "telemetry_id": "TEL-1010",
            "shipment_id": "SHP-5003",
            "vehicle_id": "VEH-HR55-410",
            "reefer_temp_c": 7.1,
            "ambient_temp_c": 42.5,
            "door_open": True,
            "battery_pct": 87.0,
            "speed_kmph": 0.0,
            "event_ts": "2026-06-03T10:30:00Z",
            "enqueued_ts": "2026-06-03T10:30:05Z",
        },
        {
            "telemetry_id": "TEL-1011",
            "shipment_id": "SHP-5003",
            "vehicle_id": "VEH-HR55-410",
            "reefer_temp_c": 4.8,
            "ambient_temp_c": 40.1,
            "door_open": False,
            "battery_pct": 81.0,
            "speed_kmph": 60.0,
            "event_ts": "2026-06-03T13:00:00Z",
            "enqueued_ts": "2026-06-03T13:00:02Z",
        },
        # SHP-5004: Compliant biologics
        {
            "telemetry_id": "TEL-1012",
            "shipment_id": "SHP-5004",
            "vehicle_id": "VEH-TS09-778",
            "reefer_temp_c": 4.4,
            "ambient_temp_c": 34.5,
            "door_open": False,
            "battery_pct": 95.0,
            "speed_kmph": 70.0,
            "event_ts": "2026-06-03T12:00:00Z",
            "enqueued_ts": "2026-06-03T12:00:03Z",
        },
        {
            "telemetry_id": "TEL-1013",
            "shipment_id": "SHP-5004",
            "vehicle_id": "VEH-TS09-778",
            "reefer_temp_c": 4.7,
            "ambient_temp_c": 35.1,
            "door_open": False,
            "battery_pct": 88.0,
            "speed_kmph": 67.0,
            "event_ts": "2026-06-03T17:00:00Z",
            "enqueued_ts": "2026-06-03T17:00:04Z",
        },
        # SHP-5012: Western Ghats tunnel 11-min delayed packet (within 15-min watermark -> ACCEPTED!)
        {
            "telemetry_id": "TEL-1014",
            "shipment_id": "SHP-5012",
            "vehicle_id": "VEH-KA01-204",
            "reefer_temp_c": 4.1,
            "ambient_temp_c": 29.0,
            "door_open": False,
            "battery_pct": 91.0,
            "speed_kmph": 48.0,
            "event_ts": "2026-06-04T10:02:00Z",
            "enqueued_ts": "2026-06-04T10:13:00Z",
        },
        {
            "telemetry_id": "TEL-1015",
            "shipment_id": "SHP-5012",
            "vehicle_id": "VEH-KA01-204",
            "reefer_temp_c": 4.3,
            "ambient_temp_c": 28.4,
            "door_open": False,
            "battery_pct": 85.0,
            "speed_kmph": 54.0,
            "event_ts": "2026-06-04T13:00:00Z",
            "enqueued_ts": "2026-06-04T13:00:03Z",
        },
        # Dead-Letter / Quarantine records
        {
            "telemetry_id": "TEL-BAD-01",
            "shipment_id": "SHP-5001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": -299.0,  # Broken PT100 probe fault (< -80 C)
            "ambient_temp_c": 38.0,
            "door_open": False,
            "battery_pct": 85.0,
            "speed_kmph": 61.0,
            "event_ts": "2026-06-02T12:00:00Z",
            "enqueued_ts": "2026-06-02T12:00:03Z",
        },
        {
            "telemetry_id": "TEL-BAD-02",
            "shipment_id": "SHP-5012",
            "vehicle_id": "VEH-KA01-204",
            "reefer_temp_c": 4.5,
            "ambient_temp_c": 30.0,
            "door_open": False,
            "battery_pct": 80.0,
            "speed_kmph": 50.0,
            # Delayed > 48 hours (> 15-min watermark) -> routed to quarantine
            "event_ts": "2026-06-02T09:00:00Z",
            "enqueued_ts": "2026-06-04T10:30:00Z",
        },
        {
            "telemetry_id": "TEL-BAD-03",
            "shipment_id": "",  # Missing shipment business key
            "vehicle_id": "VEH-UNKNOWN",
            "reefer_temp_c": 5.0,
            "ambient_temp_c": 32.0,
            "door_open": False,
            "battery_pct": 50.0,
            "speed_kmph": 0.0,
            "event_ts": "2026-06-04T11:00:00Z",
            "enqueued_ts": "2026-06-04T11:00:02Z",
        },
    ]

    _write_jsonl(source_erp_dir / "cold_storage_hubs_cdc.jsonl", hubs_w1)
    _write_jsonl(source_erp_dir / "carrier_contracts.jsonl", carriers_w1)
    _write_jsonl(source_erp_dir / "erp_shipments_cdc.jsonl", shipments_w1)

    return {
        "wave": "wave_01",
        "hubs_rows": len(hubs_w1),
        "carriers_rows": len(carriers_w1),
        "shipments_rows": len(shipments_w1),
        "telemetry_events": telemetry_w1,
    }


def append_wave_02_sources(source_erp_dir: Path) -> dict[str, Any]:
    """Append Wave 02 incremental ERP changes (CDC + schema evolution) & Wave 02 IoT telemetry."""
    hubs_w2 = [
        # HUB-PUN-01 upgraded from STANDARD_CHILL (450 pallets) -> ULTRA_LOW_PHARMA (700 pallets)
        {
            "hub_id": "HUB-PUN-01",
            "hub_name": "Pune Chakan Cold Depot",
            "region": "WEST",
            "city": "Pune",
            "cold_chain_tier": "ULTRA_LOW_PHARMA",
            "pallet_capacity": 700,
            "op": "U",
            "updated_at": "2026-06-05T08:00:00Z",
        },
        # Duplicate CDC event in upstream extract to test Silver deduplication
        {
            "hub_id": "HUB-PUN-01",
            "hub_name": "Pune Chakan Cold Depot",
            "region": "WEST",
            "city": "Pune",
            "cold_chain_tier": "ULTRA_LOW_PHARMA",
            "pallet_capacity": 700,
            "op": "U",
            "updated_at": "2026-06-05T08:00:00Z",
        },
        # HUB-OLD-07 decommissioned via CDC Delete ('D')
        {
            "hub_id": "HUB-OLD-07",
            "hub_name": "Nashik Legacy Annex",
            "region": "WEST",
            "city": "Nashik",
            "cold_chain_tier": "AMBIENT_BUFFER",
            "pallet_capacity": 180,
            "op": "D",
            "updated_at": "2026-06-05T09:00:00Z",
        },
        # Brand-new Nagpur hub inserted
        {
            "hub_id": "HUB-NAG-01",
            "hub_name": "Nagpur Zero-Mile MedHub",
            "region": "CENTRAL",
            "city": "Nagpur",
            "cold_chain_tier": "STANDARD_CHILL",
            "pallet_capacity": 520,
            "op": "I",
            "updated_at": "2026-06-05T10:00:00Z",
        },
    ]

    carriers_w2 = [
        # CAR-01 renegotiates freight rate & penalty (SCD Type-1 overwrite)
        {
            "carrier_id": "CAR-01",
            "carrier_name": "SnowLine Express Logistics",
            "fleet_tier": "PHARMA_CERTIFIED",
            "rate_per_km_inr": 44.0,
            "sla_penalty_per_hr_inr": 1800.0,
            "spoilage_liability_pct": 85.0,
            "updated_at": "2026-06-05T07:00:00Z",
        },
    ]

    shipments_w2 = [
        # SHP-5001 transitions IN_TRANSIT -> DELIVERED (2.0h SLA delay) + schema evolution fields
        {
            "shipment_id": "SHP-5001",
            "origin_hub_id": "HUB-PUN-01",
            "destination_city": "Hyderabad",
            "carrier_id": "CAR-01",
            "vehicle_id": "VEH-MH12-901",
            "cargo_category": "PHARMA_BIOLOGICS",
            "cargo_value_inr": 480000.0,
            "route_distance_km": 560.0,
            "min_temp_c": 2.0,
            "max_temp_c": 8.0,
            "shipment_status": "DELIVERED",
            "dispatch_ts": "2026-06-02T06:00:00Z",
            "promised_delivery_ts": "2026-06-02T18:00:00Z",
            "delivered_ts": "2026-06-02T20:00:00Z",
            "packaging_type": "PCM_VIP_BOX",
            "route_corridor": "PUNE-HYD-NH65",
            "updated_at": "2026-06-05T11:00:00Z",
        },
        # Out-of-order stale replay event arriving in Wave 02 batch (must NOT downgrade DELIVERED!)
        {
            "shipment_id": "SHP-5001",
            "origin_hub_id": "HUB-PUN-01",
            "destination_city": "Hyderabad",
            "carrier_id": "CAR-01",
            "vehicle_id": "VEH-MH12-901",
            "cargo_category": "PHARMA_BIOLOGICS",
            "cargo_value_inr": 480000.0,
            "route_distance_km": 560.0,
            "min_temp_c": 2.0,
            "max_temp_c": 8.0,
            "shipment_status": "DISPATCHED",
            "dispatch_ts": "2026-06-02T06:00:00Z",
            "promised_delivery_ts": "2026-06-02T18:00:00Z",
            "delivered_ts": None,
            "packaging_type": "PCM_VIP_BOX",
            "route_corridor": "PUNE-HYD-NH65",
            # Note: updated_at is new in CDC log, or status is stale DISPATCHED; Silver guards both!
            "updated_at": "2026-06-05T11:05:00Z",
        },
        # SHP-6001 dispatched AFTER HUB-PUN-01 upgraded to ULTRA_LOW_PHARMA (tests SCD2 point-in-time join!)
        {
            "shipment_id": "SHP-6001",
            "origin_hub_id": "HUB-PUN-01",
            "destination_city": "Bengaluru",
            "carrier_id": "CAR-01",
            "vehicle_id": "VEH-MH12-901",
            "cargo_category": "PHARMA_BIOLOGICS",
            "cargo_value_inr": 850000.0,
            "route_distance_km": 500.0,
            "min_temp_c": 2.0,
            "max_temp_c": 8.0,
            "shipment_status": "DELIVERED",
            "dispatch_ts": "2026-06-05T12:00:00Z",
            "promised_delivery_ts": "2026-06-05T23:00:00Z",
            "delivered_ts": "2026-06-05T22:20:00Z",
            "packaging_type": "LIQUID_N2_DRY_SHIPPER",
            "route_corridor": "PUNE-BLR-NH48",
            "updated_at": "2026-06-05T22:30:00Z",
        },
        # SHP-6002 dispatched from newly opened Nagpur hub (HUB-NAG-01)
        {
            "shipment_id": "SHP-6002",
            "origin_hub_id": "HUB-NAG-01",
            "destination_city": "Hyderabad",
            "carrier_id": "CAR-02",
            "vehicle_id": "VEH-MH31-552",
            "cargo_category": "DAIRY_CHILLED",
            "cargo_value_inr": 210000.0,
            "route_distance_km": 310.0,
            "min_temp_c": 2.0,
            "max_temp_c": 8.0,
            "shipment_status": "DELIVERED",
            "dispatch_ts": "2026-06-05T13:00:00Z",
            "promised_delivery_ts": "2026-06-05T20:00:00Z",
            "delivered_ts": "2026-06-05T19:40:00Z",
            "packaging_type": "INSULATED_PALLET_WRAP",
            "route_corridor": "NAG-HYD-NH44",
            "updated_at": "2026-06-05T19:45:00Z",
        },
    ]

    telemetry_w2 = [
        {
            "telemetry_id": "TEL-2001",
            "shipment_id": "SHP-6001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 4.1,
            "ambient_temp_c": 33.0,
            "door_open": False,
            "battery_pct": 97.0,
            "speed_kmph": 66.0,
            "event_ts": "2026-06-05T14:00:00Z",
            "enqueued_ts": "2026-06-05T14:00:02Z",
        },
        {
            "telemetry_id": "TEL-2002",
            "shipment_id": "SHP-6001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 4.3,
            "ambient_temp_c": 34.2,
            "door_open": False,
            "battery_pct": 91.0,
            "speed_kmph": 69.0,
            "event_ts": "2026-06-05T18:00:00Z",
            "enqueued_ts": "2026-06-05T18:00:03Z",
        },
        {
            "telemetry_id": "TEL-2003",
            "shipment_id": "SHP-6002",
            "vehicle_id": "VEH-MH31-552",
            "reefer_temp_c": 5.0,
            "ambient_temp_c": 37.8,
            "door_open": False,
            "battery_pct": 95.0,
            "speed_kmph": 59.0,
            "event_ts": "2026-06-05T15:30:00Z",
            "enqueued_ts": "2026-06-05T15:30:04Z",
        },
        {
            "telemetry_id": "TEL-2004",
            "shipment_id": "SHP-6002",
            "vehicle_id": "VEH-MH31-552",
            "reefer_temp_c": 5.2,
            "ambient_temp_c": 36.1,
            "door_open": False,
            "battery_pct": 89.0,
            "speed_kmph": 62.0,
            "event_ts": "2026-06-05T18:15:00Z",
            "enqueued_ts": "2026-06-05T18:15:02Z",
        },
        # Sensor short-circuit spike (+145 C -> quarantined)
        {
            "telemetry_id": "TEL-BAD-04",
            "shipment_id": "SHP-6001",
            "vehicle_id": "VEH-MH12-901",
            "reefer_temp_c": 145.0,
            "ambient_temp_c": 34.0,
            "door_open": False,
            "battery_pct": 90.0,
            "speed_kmph": 65.0,
            "event_ts": "2026-06-05T19:00:00Z",
            "enqueued_ts": "2026-06-05T19:00:03Z",
        },
    ]

    for fname, new_rows in (
        ("cold_storage_hubs_cdc.jsonl", hubs_w2),
        ("carrier_contracts.jsonl", carriers_w2),
        ("erp_shipments_cdc.jsonl", shipments_w2),
    ):
        fpath = source_erp_dir / fname
        with fpath.open("a", encoding="utf-8") as fp:
            for row in new_rows:
                fp.write(json.dumps(row, sort_keys=True) + "\n")

    return {
        "wave": "wave_02",
        "hubs_rows_appended": len(hubs_w2),
        "carriers_rows_appended": len(carriers_w2),
        "shipments_rows_appended": len(shipments_w2),
        "telemetry_events": telemetry_w2,
    }
