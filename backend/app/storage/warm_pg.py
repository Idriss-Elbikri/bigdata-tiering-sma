from contextlib import contextmanager
from typing import Any, List, Optional
import psycopg2
from psycopg2.extras import Json, RealDictCursor

from backend.app.config import settings
from backend.app.storage.base import (
    BaseStorageTier,
    DataMetadata,
    MigrationStatus,
    StorageTier,
)


class WarmPostgresStorage(BaseStorageTier):
    """
    Implémente le niveau WARM (PostgreSQL) ainsi que le registre central
    des métadonnées de toutes les données (Hot, Warm, Archive).
    """

    tier_name: StorageTier = StorageTier.WARM

    def __init__(self) -> None:
        self._conn_params = {
            "host": settings.PG_HOST,
            "port": settings.PG_PORT,
            "user": settings.PG_USER,
            "password": settings.PG_PASSWORD,
            "dbname": settings.PG_DB,
        }
        self._init_tables()

    @contextmanager
    def _get_cursor(self, dict_cursor: bool = False):
        conn = psycopg2.connect(**self._conn_params)
        try:
            cursor_factory = RealDictCursor if dict_cursor else None
            with conn.cursor(cursor_factory=cursor_factory) as cur:
                yield cur
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def _init_tables(self) -> None:
        """Crée automatiquement les tables si elles n'existent pas encore."""
        create_warm_table = """
        CREATE TABLE IF NOT EXISTS warm_data (
            data_id VARCHAR(255) PRIMARY KEY,
            payload JSONB NOT NULL,
            stored_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        );
        """
        create_metadata_table = """
        CREATE TABLE IF NOT EXISTS data_metadata (
            data_id VARCHAR(255) PRIMARY KEY,
            tier VARCHAR(20) NOT NULL,
            status VARCHAR(20) NOT NULL,
            size_kb DOUBLE PRECISION NOT NULL,
            category VARCHAR(100) NOT NULL DEFAULT 'general',
            created_at TIMESTAMPTZ NOT NULL,
            last_accessed_at TIMESTAMPTZ NOT NULL,
            last_migrated_at TIMESTAMPTZ NULL,
            access_count INTEGER NOT NULL DEFAULT 1,
            checksum VARCHAR(128) NULL
        );
        """
        with self._get_cursor() as cur:
            cur.execute(create_warm_table)
            cur.execute(create_metadata_table)

    # ------------------------------------------------------------------
    # Méthodes imposées par le contrat BaseStorageTier (niveau WARM)
    # ------------------------------------------------------------------

    def put(self, data_id: str, payload: Any) -> bool:
        query = """
        INSERT INTO warm_data (data_id, payload, stored_at)
        VALUES (%s, %s, NOW())
        ON CONFLICT (data_id)
        DO UPDATE SET payload = EXCLUDED.payload, stored_at = NOW();
        """
        try:
            with self._get_cursor() as cur:
                cur.execute(query, (data_id, Json(payload)))
            return True
        except Exception as exc:
            print(f"[WarmPG] Erreur put({data_id}): {exc}")
            return False

    def get(self, data_id: str) -> Optional[Any]:
        query = "SELECT payload FROM warm_data WHERE data_id = %s;"
        with self._get_cursor() as cur:
            cur.execute(query, (data_id,))
            row = cur.fetchone()
            return row[0] if row else None

    def delete(self, data_id: str) -> bool:
        query = "DELETE FROM warm_data WHERE data_id = %s;"
        with self._get_cursor() as cur:
            cur.execute(query, (data_id,))
            return cur.rowcount > 0

    def exists(self, data_id: str) -> bool:
        query = "SELECT 1 FROM warm_data WHERE data_id = %s;"
        with self._get_cursor() as cur:
            cur.execute(query, (data_id,))
            return cur.fetchone() is not None

    def get_usage_mb(self) -> float:
        query = "SELECT COALESCE(SUM(pg_column_size(payload)), 0) FROM warm_data;"
        with self._get_cursor() as cur:
            cur.execute(query)
            total_bytes = cur.fetchone()[0] or 0
            return round(total_bytes / (1024 * 1024), 4)

    # ------------------------------------------------------------------
    # Méthodes de gestion du registre central des métadonnées
    # ------------------------------------------------------------------

    def upsert_metadata(self, meta: DataMetadata) -> bool:
        query = """
        INSERT INTO data_metadata (
            data_id, tier, status, size_kb, category,
            created_at, last_accessed_at, last_migrated_at,
            access_count, checksum
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (data_id) DO UPDATE SET
            tier = EXCLUDED.tier,
            status = EXCLUDED.status,
            size_kb = EXCLUDED.size_kb,
            category = EXCLUDED.category,
            last_accessed_at = EXCLUDED.last_accessed_at,
            last_migrated_at = EXCLUDED.last_migrated_at,
            access_count = EXCLUDED.access_count,
            checksum = EXCLUDED.checksum;
        """
        with self._get_cursor() as cur:
            cur.execute(
                query,
                (
                    meta.data_id,
                    meta.tier.value,
                    meta.status.value,
                    meta.size_kb,
                    meta.category,
                    meta.created_at,
                    meta.last_accessed_at,
                    meta.last_migrated_at,
                    meta.access_count,
                    meta.checksum,
                ),
            )
        return True

    def get_metadata(self, data_id: str) -> Optional[DataMetadata]:
        query = "SELECT * FROM data_metadata WHERE data_id = %s;"
        with self._get_cursor(dict_cursor=True) as cur:
            cur.execute(query, (data_id,))
            row = cur.fetchone()
            if not row:
                return None
            return DataMetadata(
                data_id=row["data_id"],
                tier=StorageTier(row["tier"]),
                status=MigrationStatus(row["status"]),
                size_kb=row["size_kb"],
                category=row["category"],
                created_at=row["created_at"],
                last_accessed_at=row["last_accessed_at"],
                last_migrated_at=row["last_migrated_at"],
                access_count=row["access_count"],
                checksum=row["checksum"],
            )

    def update_tier_and_status(
        self,
        data_id: str,
        tier: Optional[StorageTier] = None,
        status: Optional[MigrationStatus] = None,
        mark_migrated: bool = False,
    ) -> bool:
        """Met à jour le niveau et/ou le verrou de migration d'une donnée."""
        current = self.get_metadata(data_id)
        if not current:
            return False

        new_tier = tier.value if tier else current.tier.value
        new_status = status.value if status else current.status.value
        query = """
        UPDATE data_metadata
        SET tier = %s,
            status = %s,
            last_migrated_at = CASE WHEN %s THEN NOW() ELSE last_migrated_at END
        WHERE data_id = %s;
        """
        with self._get_cursor() as cur:
            cur.execute(query, (new_tier, new_status, mark_migrated, data_id))
            return cur.rowcount > 0

    def list_all_metadata(self, tier: Optional[StorageTier] = None) -> List[DataMetadata]:
        if tier:
            query = "SELECT * FROM data_metadata WHERE tier = %s ORDER BY last_accessed_at DESC;"
            params = (tier.value,)
        else:
            query = "SELECT * FROM data_metadata ORDER BY last_accessed_at DESC;"
            params = ()

        with self._get_cursor(dict_cursor=True) as cur:
            cur.execute(query, params)
            rows = cur.fetchall()

        return [
            DataMetadata(
                data_id=r["data_id"],
                tier=StorageTier(r["tier"]),
                status=MigrationStatus(r["status"]),
                size_kb=r["size_kb"],
                category=r["category"],
                created_at=r["created_at"],
                last_accessed_at=r["last_accessed_at"],
                last_migrated_at=r["last_migrated_at"],
                access_count=r["access_count"],
                checksum=r["checksum"],
            )
            for r in rows
        ]