import json
from typing import Any, Optional
import redis

from backend.app.config import settings
from backend.app.storage.base import BaseStorageTier, StorageTier


class HotRedisStorage(BaseStorageTier):
    tier_name: str = StorageTier.HOT.value
    KEY_PREFIX: str = "hot:"

    def __init__(self) -> None:
        self.client = redis.Redis(
            host=settings.REDIS_HOST,
            port=settings.REDIS_PORT,
            db=settings.REDIS_DB,
            decode_responses=True,
        )

    def _key(self, data_id: str) -> str:
        return f"{self.KEY_PREFIX}{data_id}"

    def put(self, data_id: str, payload: Any) -> bool:
        try:
            serialized = json.dumps(payload, ensure_ascii=False)
            self.client.set(self._key(data_id), serialized)
            return True
        except Exception:
            return False

    def get(self, data_id: str) -> Optional[Any]:
        raw = self.client.get(self._key(data_id))
        if raw is None:
            return None
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return raw

    def delete(self, data_id: str) -> bool:
        return bool(self.client.delete(self._key(data_id)))

    def exists(self, data_id: str) -> bool:
        return bool(self.client.exists(self._key(data_id)))

    def get_usage_mb(self) -> float:
        info = self.client.info("memory")
        used_bytes = info.get("used_memory", 0)
        return round(used_bytes / (1024 * 1024), 4)