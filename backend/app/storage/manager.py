from datetime import datetime, timezone
import json
import sys
from typing import Any, Dict, Optional

from backend.app.config import settings
from backend.app.storage.archive_minio import ArchiveMinioStorage
from backend.app.storage.base import BaseStorageTier, DataMetadata, MigrationStatus, StorageItem, StorageTier
from backend.app.storage.hot_redis import HotRedisStorage


class _FallbackWarmStorage(BaseStorageTier):
    """Repli temporaire si warm_pg.py ou psycopg2 n'est pas encore disponible."""

    tier_name: str = StorageTier.WARM.value

    def __init__(self) -> None:
        self._items: Dict[str, Any] = {}

    def put(self, data_id: str, payload: Any) -> bool:
        self._items[data_id] = payload
        return True

    def get(self, data_id: str) -> Optional[Any]:
        return self._items.get(data_id)

    def delete(self, data_id: str) -> bool:
        return self._items.pop(data_id, None) is not None

    def exists(self, data_id: str) -> bool:
        return data_id in self._items

    def get_usage_mb(self) -> float:
        total_bytes = sum(len(json.dumps(v, ensure_ascii=False).encode("utf-8")) for v in self._items.values())
        return round(total_bytes / (1024 * 1024), 4)


def _load_warm_tier() -> BaseStorageTier:
    try:
        from backend.app.storage.warm_pg import WarmPostgresStorage  # type: ignore

        return WarmPostgresStorage()
    except Exception:
        return _FallbackWarmStorage()


class StorageManager:
    """Coordonne les accès sur Hot, Warm et Archive ainsi que le registre PostgreSQL des métadonnées."""

    META_PREFIX = "meta:"

    def __init__(self) -> None:
        self.hot = HotRedisStorage()
        self.warm = _load_warm_tier()
        self.archive = ArchiveMinioStorage()
        self.tiers: Dict[StorageTier, BaseStorageTier] = {
            StorageTier.HOT: self.hot,
            StorageTier.WARM: self.warm,
            StorageTier.ARCHIVE: self.archive,
        }
        self._metadata_cache: Dict[str, DataMetadata] = {}

    def _estimate_size_kb(self, payload: Any) -> float:
        try:
            size_bytes = len(json.dumps(payload, ensure_ascii=False).encode("utf-8"))
        except Exception:
            size_bytes = sys.getsizeof(payload)
        return round(size_bytes / 1024, 4)

    def _save_metadata(self, meta: DataMetadata) -> None:
        self._metadata_cache[meta.data_id] = meta
        if hasattr(self.warm, "upsert_metadata"):
            self.warm.upsert_metadata(meta)
        try:
            self.hot.client.set(f"{self.META_PREFIX}{meta.data_id}", meta.model_dump_json())
        except Exception:
            pass

    def get_metadata(self, data_id: str) -> Optional[DataMetadata]:
        if hasattr(self.warm, "get_metadata"):
            meta = self.warm.get_metadata(data_id)
            if meta is not None:
                self._metadata_cache[data_id] = meta
                return meta
        if data_id in self._metadata_cache:
            return self._metadata_cache[data_id]
        try:
            raw = self.hot.client.get(f"{self.META_PREFIX}{data_id}")
            if raw:
                meta = DataMetadata.model_validate_json(raw)
                self._metadata_cache[data_id] = meta
                return meta
        except Exception:
            pass
        return None

    def put_item(
        self,
        data_id: str,
        payload: Any,
        tier: StorageTier = StorageTier.HOT,
        category: str = "general",
        size_kb: Optional[float] = None,
    ) -> StorageItem:
        target_storage = self.tiers[tier]
        success = target_storage.put(data_id, payload)
        if not success:
            raise RuntimeError(f"Échec de l'écriture de '{data_id}' sur le niveau '{tier.value}'.")

        existing = self.get_metadata(data_id)
        now = datetime.now(timezone.utc)
        actual_size_kb = size_kb if size_kb is not None else self._estimate_size_kb(payload)

        if existing:
            meta = existing.model_copy(
                update={
                    "tier": tier,
                    "status": MigrationStatus.STABLE,
                    "size_kb": actual_size_kb,
                    "category": category or existing.category,
                    "access_count": existing.access_count + 1,
                    "last_accessed_at": now,
                }
            )
        else:
            meta = DataMetadata(
                data_id=data_id,
                tier=tier,
                status=MigrationStatus.STABLE,
                size_kb=actual_size_kb,
                category=category,
                access_count=1,
                created_at=now,
                last_accessed_at=now,
            )

        self._save_metadata(meta)
        return StorageItem(metadata=meta, payload=payload)

    def get_item(self, data_id: str) -> Optional[StorageItem]:
        meta = self.get_metadata(data_id)

        search_order = []
        if meta is not None:
            search_order.append(meta.tier)
        for t in (StorageTier.HOT, StorageTier.WARM, StorageTier.ARCHIVE):
            if t not in search_order:
                search_order.append(t)

        for tier in search_order:
            payload = self.tiers[tier].get(data_id)
            if payload is not None:
                now = datetime.now(timezone.utc)
                if meta is None:
                    meta = DataMetadata(
                        data_id=data_id,
                        tier=tier,
                        status=MigrationStatus.STABLE,
                        size_kb=self._estimate_size_kb(payload),
                        access_count=1,
                        created_at=now,
                        last_accessed_at=now,
                    )
                else:
                    meta = meta.model_copy(
                        update={
                            "tier": tier,
                            "access_count": meta.access_count + 1,
                            "last_accessed_at": now,
                        }
                    )
                self._save_metadata(meta)
                return StorageItem(metadata=meta, payload=payload)

        return None

    def delete_item(self, data_id: str) -> bool:
        deleted = False
        for storage in self.tiers.values():
            if storage.delete(data_id):
                deleted = True
        self._metadata_cache.pop(data_id, None)
        if hasattr(self.warm, "_get_cursor"):
            try:
                with self.warm._get_cursor() as cur:
                    cur.execute("DELETE FROM data_metadata WHERE data_id = %s;", (data_id,))
            except Exception:
                pass
        try:
            self.hot.client.delete(f"{self.META_PREFIX}{data_id}")
        except Exception:
            pass
        return deleted

    def get_stats(self) -> Dict[str, Any]:
        hot_mb = self.hot.get_usage_mb()
        warm_mb = self.warm.get_usage_mb()
        archive_mb = self.archive.get_usage_mb()
        tracked = (
            len(self.warm.list_all_metadata())
            if hasattr(self.warm, "list_all_metadata")
            else len(self._metadata_cache)
        )

        return {
            "tiers": {
                "hot": {
                    "usage_mb": hot_mb,
                    "capacity_mb": settings.HOT_CAPACITY_MB,
                },
                "warm": {
                    "usage_mb": warm_mb,
                    "capacity_mb": settings.WARM_CAPACITY_MB,
                },
                "archive": {
                    "usage_mb": archive_mb,
                },
            },
            "tracked_items": tracked,
        }