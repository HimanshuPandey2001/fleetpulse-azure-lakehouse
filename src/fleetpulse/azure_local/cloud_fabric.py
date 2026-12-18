"""Dual-mode Azure Cloud Fabric: Key Vault, ADLS Gen2 (Azurite / Azure SDK), and Event Hubs.

How this works on any machine:
1. If `AZURE_STORAGE_CONNECTION_STRING` (e.g. Microsoft Azurite on `127.0.0.1:10000` or an Azure
   Storage Account) or `AZURE_STORAGE_ACCOUNT_URL` (Managed Identity) is set and `azure-storage-blob`
   is installed, `ADLSGen2Client` talks directly to the real Azure Blob / ADLS APIs.
2. Otherwise, it seamlessly uses a deterministic local ADLS Gen2 Hierarchical Namespace layout under
   `data/local_cloud/adls_gen2/<container>/<dir>/<file>`, recording authentic `abfss://` URIs and
   SHA-256 ETags so the entire Azure architecture runs offline on any laptop in seconds.
3. `EventHubBroker` implements hash-partitioned streams (`partition_key -> partition_id`), sequence
   numbers, offsets, Event Hubs Capture to ADLS Gen2, and Consumer Group checkpointing.
"""

from __future__ import annotations

import hashlib
import json
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


DEFAULT_STORAGE_ACCOUNT = "stfleetpulsedev"
DEFAULT_EVENTHUB_NAMESPACE = "ehns-fleetpulse-dev"
DEFAULT_KEYVAULT_NAME = "kv-fleetpulse-dev"


def sha256_hex(payload: bytes | str) -> str:
    raw = payload.encode("utf-8") if isinstance(payload, str) else payload
    return hashlib.sha256(raw).hexdigest()


class KeyVaultClient:
    """Resolves secrets from Azure Key Vault, environment variables, or local mock vault."""

    def __init__(self, cloud_root: Path, vault_name: str = DEFAULT_KEYVAULT_NAME) -> None:
        self.vault_name = vault_name
        self.vault_dir = cloud_root / "keyvault" / vault_name
        self.vault_dir.mkdir(parents=True, exist_ok=True)
        self.secrets_file = self.vault_dir / "secrets.json"
        self.audit_file = self.vault_dir / "rbac_audit.jsonl"
        self._seed_default_dev_secrets()

    def _seed_default_dev_secrets(self) -> None:
        if self.secrets_file.exists():
            return
        defaults = {
            "adls-storage-conn-str": os.environ.get(
                "AZURE_STORAGE_CONNECTION_STRING",
                "LocalEmulator=true;AccountName=stfleetpulsedev;",
            ),
            "eventhub-iot-conn-str": os.environ.get(
                "AZURE_EVENTHUB_CONNECTION_STRING",
                "Endpoint=sb://ehns-fleetpulse-dev.servicebus.windows.net/;EntityPath=eh-iot-telemetry;",
            ),
            "azuresql-erp-conn-str": os.environ.get(
                "DATABASE_URL",
                "sqlite:///data/warehouse/fleetpulse_synapse.db",
            ),
        }
        self.secrets_file.write_text(json.dumps(defaults, indent=2), encoding="utf-8")

    def get_secret(self, secret_name: str, caller_identity: str = "mi-adf-fleetpulse-dev") -> str:
        env_map = {
            "adls-storage-conn-str": "AZURE_STORAGE_CONNECTION_STRING",
            "eventhub-iot-conn-str": "AZURE_EVENTHUB_CONNECTION_STRING",
            "azuresql-erp-conn-str": "DATABASE_URL",
        }
        kv_url = os.environ.get("AZURE_KEYVAULT_URL", "").strip()
        if kv_url:
            from azure.identity import DefaultAzureCredential
            from azure.keyvault.secrets import SecretClient

            client = SecretClient(vault_url=kv_url, credential=DefaultAzureCredential())
            val = client.get_secret(secret_name).value or ""
            self._log_access(secret_name, caller_identity, backend="azure-keyvault")
            return val

        mapped_env = env_map.get(secret_name)
        if mapped_env and os.environ.get(mapped_env):
            self._log_access(secret_name, caller_identity, backend="env-override")
            return os.environ[mapped_env]

        secrets = json.loads(self.secrets_file.read_text(encoding="utf-8"))
        if secret_name not in secrets:
            raise KeyError(f"Secret '{secret_name}' not found in Key Vault '{self.vault_name}'")
        self._log_access(secret_name, caller_identity, backend="local-keyvault-emulator")
        return str(secrets[secret_name])

    def _log_access(self, secret_name: str, caller_identity: str, backend: str) -> None:
        entry = {
            "ts": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "vault": self.vault_name,
            "secret_name": secret_name,
            "caller_managed_identity": caller_identity,
            "backend": backend,
            "result": "ALLOW_RBAC_KEYVAULT_SECRETS_USER",
        }
        with self.audit_file.open("a", encoding="utf-8") as fp:
            fp.write(json.dumps(entry) + "\n")


@dataclass
class BlobObjectMeta:
    container: str
    blob_path: str
    abfss_uri: str
    size_bytes: int
    etag: str
    backend: str


class ADLSGen2Client:
    """Interacts with Azure Blob / ADLS Gen2 (Azurite or Azure) with automatic local HNS fallback."""

    CONTAINERS = ("landing", "bronze", "silver", "gold", "checkpoints")

    def __init__(
        self,
        cloud_root: Path,
        storage_account: str = DEFAULT_STORAGE_ACCOUNT,
        connection_string: str | None = None,
    ) -> None:
        self.cloud_root = cloud_root
        self.storage_account = storage_account
        self.local_hns_root = cloud_root / "adls_gen2" / storage_account
        self.conn_str = (
            connection_string
            if connection_string is not None
            else os.environ.get("AZURE_STORAGE_CONNECTION_STRING", "").strip()
        )
        self.account_url = os.environ.get("AZURE_STORAGE_ACCOUNT_URL", "").strip()
        self._blob_service = self._init_azure_sdk_client()
        self.backend_name = "azurite_or_azure_sdk" if self._blob_service is not None else "local_hns_emulator"
        self.ensure_containers()

    def _init_azure_sdk_client(self) -> Any:
        if not self.conn_str and not self.account_url:
            return None
        if self.conn_str.startswith("LocalEmulator="):
            return None
        try:
            from azure.storage.blob import BlobServiceClient

            if self.conn_str:
                return BlobServiceClient.from_connection_string(self.conn_str)
            from azure.identity import DefaultAzureCredential

            return BlobServiceClient(account_url=self.account_url, credential=DefaultAzureCredential())
        except ImportError:
            return None

    def abfss_uri(self, container: str, blob_path: str) -> str:
        clean_path = blob_path.lstrip("/").replace("\\", "/")
        return f"abfss://{container}@{self.storage_account}.dfs.core.windows.net/{clean_path}"

    def ensure_containers(self) -> None:
        for c in self.CONTAINERS:
            (self.local_hns_root / c).mkdir(parents=True, exist_ok=True)
            if self._blob_service is not None:
                container_client = self._blob_service.get_container_client(c)
                if not container_client.exists():
                    container_client.create_container()

    def upload_bytes(
        self,
        container: str,
        blob_path: str,
        payload: bytes,
        storage_tier: str = "Hot",
    ) -> BlobObjectMeta:
        clean_path = blob_path.lstrip("/").replace("\\", "/")
        etag = sha256_hex(payload)[:32]
        uri = self.abfss_uri(container, clean_path)

        # Always mirror to local HNS path so PySpark/DuckDB/SQLite can also inspect files locally
        local_file = self.local_hns_root / container / clean_path
        local_file.parent.mkdir(parents=True, exist_ok=True)
        local_file.write_bytes(payload)

        meta_file = local_file.with_suffix(local_file.suffix + ".meta.json")
        meta_file.write_text(
            json.dumps(
                {
                    "abfss_uri": uri,
                    "etag": etag,
                    "size_bytes": len(payload),
                    "storage_tier": storage_tier,
                    "backend": self.backend_name,
                    "uploaded_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
                },
                indent=2,
            ),
            encoding="utf-8",
        )

        if self._blob_service is not None:
            blob_client = self._blob_service.get_blob_client(container=container, blob=clean_path)
            blob_client.upload_blob(payload, overwrite=True)

        return BlobObjectMeta(
            container=container,
            blob_path=clean_path,
            abfss_uri=uri,
            size_bytes=len(payload),
            etag=etag,
            backend=self.backend_name,
        )

    def upload_text(self, container: str, blob_path: str, text: str, storage_tier: str = "Hot") -> BlobObjectMeta:
        return self.upload_bytes(container, blob_path, text.encode("utf-8"), storage_tier=storage_tier)

    def download_bytes(self, container: str, blob_path: str) -> bytes:
        clean_path = blob_path.lstrip("/").replace("\\", "/")
        if self._blob_service is not None:
            blob_client = self._blob_service.get_blob_client(container=container, blob=clean_path)
            if blob_client.exists():
                return blob_client.download_blob().readall()
        local_file = self.local_hns_root / container / clean_path
        return local_file.read_bytes()

    def download_text(self, container: str, blob_path: str) -> str:
        return self.download_bytes(container, blob_path).decode("utf-8")

    def exists(self, container: str, blob_path: str) -> bool:
        clean_path = blob_path.lstrip("/").replace("\\", "/")
        if self._blob_service is not None:
            return bool(self._blob_service.get_blob_client(container=container, blob=clean_path).exists())
        return (self.local_hns_root / container / clean_path).exists()

    def list_blobs(self, container: str, prefix: str = "") -> list[str]:
        clean_prefix = prefix.lstrip("/").replace("\\", "/")
        if self._blob_service is not None:
            container_client = self._blob_service.get_container_client(container)
            return sorted(
                b.name
                for b in container_client.list_blobs(name_starts_with=clean_prefix)
                if not b.name.endswith(".meta.json")
            )
        base = self.local_hns_root / container
        results: list[str] = []
        for p in base.rglob("*"):
            if p.is_file() and not p.name.endswith(".meta.json"):
                rel = p.relative_to(base).as_posix()
                if rel.startswith(clean_prefix):
                    results.append(rel)
        return sorted(results)


class EventHubBroker:
    """Partitioned Azure Event Hubs emulator & SDK bridge with Consumer Group checkpointing."""

    def __init__(
        self,
        cloud_root: Path,
        adls: ADLSGen2Client,
        hub_name: str = "eh-iot-telemetry",
        num_partitions: int = 2,
    ) -> None:
        self.hub_name = hub_name
        self.num_partitions = num_partitions
        self.adls = adls
        self.hub_dir = cloud_root / "eventhubs" / DEFAULT_EVENTHUB_NAMESPACE / hub_name
        self.hub_dir.mkdir(parents=True, exist_ok=True)
        for pid in range(num_partitions):
            pfile = self.hub_dir / f"partition_{pid}.jsonl"
            if not pfile.exists():
                pfile.write_text("", encoding="utf-8")

    def partition_for_key(self, partition_key: str) -> int:
        digest = int(sha256_hex(partition_key)[:8], 16)
        return digest % self.num_partitions

    def publish_batch(self, events: list[dict[str, Any]], partition_key_field: str = "vehicle_id") -> dict[int, int]:
        """Publish telemetry events across partitions and write Event Hubs Capture to ADLS Bronze."""
        counts = {pid: 0 for pid in range(self.num_partitions)}
        enqueued_now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        capture_buffers: dict[int, list[str]] = {pid: [] for pid in range(self.num_partitions)}

        # Optional real Azure Event Hubs forwarder if live connection string is configured
        live_conn = os.environ.get("AZURE_EVENTHUB_CONNECTION_STRING", "").strip()
        if live_conn and not live_conn.startswith("Endpoint=sb://ehns-fleetpulse-dev"):
            try:
                from azure.eventhub import EventData, EventHubProducerClient

                with EventHubProducerClient.from_connection_string(live_conn, eventhub_name=self.hub_name) as prod:
                    batch = prod.create_batch()
                    for ev in events:
                        batch.add(EventData(json.dumps(ev)))
                    prod.send_batch(batch)
            except ImportError:
                pass

        for ev in events:
            pkey = str(ev.get(partition_key_field) or "default")
            pid = self.partition_for_key(pkey)
            pfile = self.hub_dir / f"partition_{pid}.jsonl"
            existing_lines = pfile.read_text(encoding="utf-8").splitlines()
            seq_no = len(existing_lines) + 1
            byte_offset = pfile.stat().st_size

            envelope = {
                "body": ev,
                "system_properties": {
                    "x-opt-partition-key": pkey,
                    "x-opt-sequence-number": seq_no,
                    "x-opt-offset": byte_offset,
                    "x-opt-enqueued-time": str(ev.get("enqueued_ts") or enqueued_now),
                    "partition_id": pid,
                },
            }
            serialized = json.dumps(envelope, sort_keys=True)
            with pfile.open("a", encoding="utf-8") as fp:
                fp.write(serialized + "\n")
            capture_buffers[pid].append(serialized)
            counts[pid] += 1

        # Materialize Event Hubs Capture blobs into ADLS Gen2 `bronze/eh_capture/...`
        capture_stamp = datetime.now(timezone.utc).strftime("%Y/%m/%d/%H%M%S_%f")
        for pid, lines in capture_buffers.items():
            if lines:
                self.adls.upload_text(
                    container="bronze",
                    blob_path=f"eh_capture/{self.hub_name}/partition={pid}/{capture_stamp}.jsonl",
                    text="\n".join(lines) + "\n",
                )
        return counts

    def _checkpoint_blob_path(self, consumer_group: str) -> str:
        return f"eventhubs/{self.hub_name}/{consumer_group}/offsets.json"

    def get_committed_offsets(self, consumer_group: str) -> dict[str, int]:
        ckpt_path = self._checkpoint_blob_path(consumer_group)
        if not self.adls.exists("checkpoints", ckpt_path):
            return {str(pid): 0 for pid in range(self.num_partitions)}
        return json.loads(self.adls.download_text("checkpoints", ckpt_path))

    def read_from_consumer_group(self, consumer_group: str = "cg-databricks-bronze") -> tuple[list[dict[str, Any]], dict[str, int]]:
        """Read only uncommitted events across all partitions since the consumer group's last checkpoint."""
        committed = self.get_committed_offsets(consumer_group)
        new_offsets = dict(committed)
        events_out: list[dict[str, Any]] = []

        for pid in range(self.num_partitions):
            last_seq = int(committed.get(str(pid), 0))
            pfile = self.hub_dir / f"partition_{pid}.jsonl"
            lines = [ln for ln in pfile.read_text(encoding="utf-8").splitlines() if ln.strip()]
            for ln in lines:
                envelope = json.loads(ln)
                seq_no = int(envelope["system_properties"]["x-opt-sequence-number"])
                if seq_no > last_seq:
                    events_out.append(envelope)
                    new_offsets[str(pid)] = max(new_offsets.get(str(pid), 0), seq_no)

        return events_out, new_offsets

    def commit_offsets(self, consumer_group: str, offsets: dict[str, int]) -> None:
        self.adls.upload_text(
            container="checkpoints",
            blob_path=self._checkpoint_blob_path(consumer_group),
            text=json.dumps(offsets, indent=2),
        )
