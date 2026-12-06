from abc import ABC, abstractmethod
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Optional
from pydantic import BaseModel, Field


class StorageTier(str, Enum):
    HOT = "hot"
    WARM = "warm"
    ARCHIVE = "archive"


class MigrationStatus(str, Enum):
    STABLE = "stable"
    MIGRATING = "migrating"  # Verrou logique pendant un transfert


class DataMetadata(BaseModel):
    data_id: str
    tier: StorageTier = StorageTier.HOT
    status: MigrationStatus = MigrationStatus.STABLE
    size_kb: float
    category: str = "general"
    created_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    last_accessed_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    last_migrated_at: Optional[datetime] = None
    access_count: int = 1
    checksum: Optional[str] = None


class StorageItem(BaseModel):
    metadata: DataMetadata
    payload: Any  # Le contenu réel (ligne de log, événement JSON, texte...)


class BaseStorageTier(ABC):
    """Contrat que chaque niveau (Hot, Warm, Archive) doit obligatoirement implémenter."""

    tier_name: StorageTier

    @abstractmethod
    def put(self, data_id: str, payload: Any) -> bool:
        """Écrit une donnée dans ce niveau. Retourne True si succès."""
        pass

    @abstractmethod
    def get(self, data_id: str) -> Optional[Any]:
        """Lit une donnée depuis ce niveau. Retourne None si absente."""
        pass

    @abstractmethod
    def delete(self, data_id: str) -> bool:
        """Supprime une donnée de ce niveau. Retourne True si supprimée."""
        pass

    @abstractmethod
    def exists(self, data_id: str) -> bool:
        """Vérifie si la donnée est présente dans ce niveau."""
        pass

    @abstractmethod
    def get_usage_mb(self) -> float:
        """Retourne l'espace actuellement occupé (en Mo) sur ce niveau."""
        pass