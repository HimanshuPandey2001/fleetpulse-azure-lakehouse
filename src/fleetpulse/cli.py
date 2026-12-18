"""Command-line entrypoint for the FleetPulse Azure Cold-Chain Lakehouse."""

from __future__ import annotations

import argparse
import json
import shutil
from pathlib import Path

from fleetpulse.warehouse.engine import FleetPulseLakehouseEngine


def resolve_project_root() -> Path:
    return Path(__file__).resolve().parents[2]


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="fleetpulse",
        description="FleetPulse Azure Lakehouse CLI (ADLS Gen2 + ADF Metadata + Event Hubs + Medallion DW)",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run_p = sub.add_parser("run-all", help="Execute Wave 01 + Wave 02 batch & streaming Azure simulation")
    run_p.add_argument("--clean", action="store_true", help="Reset local data directory before running")

    sub.add_parser("verify", help="Verify Gold SLA financial & SCD2 invariants against existing warehouse")
    sub.add_parser("inspect-adls", help="List all ADLS Gen2 containers and abfss:// URIs")

    args = parser.parse_args()
    project_root = resolve_project_root()
    data_root = project_root / "data"

    if args.command == "run-all":
        if args.clean and data_root.exists():
            shutil.rmtree(data_root)
        engine = FleetPulseLakehouseEngine(project_root=project_root)
        summary = engine.run_all_waves()
        print(json.dumps(summary, indent=2))
        return

    engine = FleetPulseLakehouseEngine(project_root=project_root)
    if args.command == "verify":
        conn = engine.connect_db()
        try:
            report = engine.verify_lakehouse_invariants(conn)
            print(json.dumps(report, indent=2))
        finally:
            conn.close()
    elif args.command == "inspect-adls":
        inventory = {
            c: [engine.adls.abfss_uri(c, b) for b in engine.adls.list_blobs(c)]
            for c in engine.adls.CONTAINERS
        }
        print(json.dumps(inventory, indent=2))


if __name__ == "__main__":
    main()
