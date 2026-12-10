import argparse
import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import pika

from backend.app.config import settings
from backend.app.storage.base import DataMetadata, MigrationStatus, StorageTier
from backend.app.storage.warm_pg import WarmPostgresStorage

MIGRATION_QUEUE = "migration_orders"


class StaticAnalystAgent:
    """
    Agent Analyste (Mode Statique) :
    Évalue périodiquement les métadonnées dans PostgreSQL et génère des ordres
    de migration (PROMOTE / DEMOTE) selon des seuils déterministes fixes.
    """

    def __init__(
        self,
        hot_min_access: int = 4,
        hot_max_idle_sec: float = 30.0,
        warm_min_access: int = 2,
        warm_max_idle_sec: float = 90.0,
        large_object_kb: float = 500.0,
        dry_run: bool = False,
    ) -> None:
        self.hot_min_access = hot_min_access
        self.hot_max_idle_sec = hot_max_idle_sec
        self.warm_min_access = warm_min_access
        self.warm_max_idle_sec = warm_max_idle_sec
        self.large_object_kb = large_object_kb
        self.dry_run = dry_run
        self.pg = WarmPostgresStorage()

    def evaluate_item(self, meta: DataMetadata, now: datetime) -> Optional[Dict[str, Any]]:
        """Applique les règles statiques sur une donnée et retourne un ordre si nécessaire."""
        if meta.status == MigrationStatus.MIGRATING:
            return None

        last_acc = meta.last_accessed_at
        if last_acc.tzinfo is None:
            last_acc = last_acc.replace(tzinfo=timezone.utc)
        idle_sec = max(0.0, (now - last_acc).total_seconds())

        target_tier: Optional[StorageTier] = None
        reason = ""

        # Règles depuis le niveau HOT
        if meta.tier == StorageTier.HOT:
            if idle_sec > self.warm_max_idle_sec and meta.access_count <= 1:
                target_tier = StorageTier.ARCHIVE
                reason = f"Inactif ({idle_sec:.1f}s) et accès unique -> archivage direct"
            elif idle_sec > self.hot_max_idle_sec or (
                meta.size_kb >= self.large_object_kb and meta.access_count < self.hot_min_access
            ):
                target_tier = StorageTier.WARM
                reason = f"Refroidissement HOT (idle={idle_sec:.1f}s, hits={meta.access_count}, size={meta.size_kb}Ko)"

        # Règles depuis le niveau WARM
        elif meta.tier == StorageTier.WARM:
            if meta.access_count >= self.hot_min_access and idle_sec <= self.hot_max_idle_sec:
                target_tier = StorageTier.HOT
                reason = f"Forte activité récente (hits={meta.access_count}, idle={idle_sec:.1f}s)"
            elif idle_sec > self.warm_max_idle_sec:
                target_tier = StorageTier.ARCHIVE
                reason = f"Inactivité prolongée en WARM ({idle_sec:.1f}s)"

        # Règles depuis le niveau ARCHIVE
        elif meta.tier == StorageTier.ARCHIVE:
            if meta.access_count >= self.hot_min_access and idle_sec <= self.hot_max_idle_sec:
                target_tier = StorageTier.HOT
                reason = f"Pic de réactivation depuis ARCHIVE (hits={meta.access_count})"
            elif meta.access_count >= self.warm_min_access and idle_sec <= self.warm_max_idle_sec:
                target_tier = StorageTier.WARM
                reason = f"Reprise d'accès depuis ARCHIVE (hits={meta.access_count})"

        if not target_tier or target_tier == meta.tier:
            return None

        tier_rank = {StorageTier.ARCHIVE: 0, StorageTier.WARM: 1, StorageTier.HOT: 2}
        action = "PROMOTE" if tier_rank[target_tier] > tier_rank[meta.tier] else "DEMOTE"

        return {
            "data_id": meta.data_id,
            "action": action,
            "source_tier": meta.tier.value,
            "target_tier": target_tier.value,
            "reason": reason,
            "metrics": {
                "access_count": meta.access_count,
                "idle_sec": round(idle_sec, 2),
                "size_kb": meta.size_kb,
            },
            "requested_by": "analyst_static",
            "timestamp": now.isoformat(),
        }

    def run_cycle(self) -> List[Dict[str, Any]]:
        """Analyse toutes les métadonnées et publie les ordres de migration."""
        now = datetime.now(timezone.utc)
        all_meta = self.pg.list_all_metadata()
        orders: List[Dict[str, Any]] = []

        for meta in all_meta:
            order = self.evaluate_item(meta, now)
            if order:
                orders.append(order)

        if orders and not self.dry_run:
            self._publish_orders(orders)

        promotes = sum(1 for o in orders if o["action"] == "PROMOTE")
        demotes = sum(1 for o in orders if o["action"] == "DEMOTE")
        mode_label = "DRY-RUN" if self.dry_run else f"RabbitMQ:{MIGRATION_QUEUE}"
        print(
            f"[AnalystStatic] Analysé={len(all_meta)} | Ordres={len(orders)} "
            f"(PROMOTE={promotes}, DEMOTE={demotes}) | Cible={mode_label}"
        )
        return orders

    def _publish_orders(self, orders: List[Dict[str, Any]]) -> None:
        credentials = pika.PlainCredentials(
            settings.RABBITMQ_USER, settings.RABBITMQ_PASSWORD
        )
        params = pika.ConnectionParameters(
            host=settings.RABBITMQ_HOST,
            port=settings.RABBITMQ_PORT,
            credentials=credentials,
        )
        connection = pika.BlockingConnection(params)
        try:
            channel = connection.channel()
            channel.queue_declare(queue=MIGRATION_QUEUE, durable=True)
            for order in orders:
                channel.basic_publish(
                    exchange="",
                    routing_key=MIGRATION_QUEUE,
                    body=json.dumps(order),
                    properties=pika.BasicProperties(delivery_mode=2),
                )
        finally:
            connection.close()

    def watch(self, interval_sec: float = 5.0, max_cycles: Optional[int] = None) -> None:
        cycle = 0
        print(f"[AnalystStatic] Démarrage de la surveillance (intervalle={interval_sec}s)...")
        while max_cycles is None or cycle < max_cycles:
            cycle += 1
            self.run_cycle()
            if max_cycles is None or cycle < max_cycles:
                time.sleep(interval_sec)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Agent Analyste Statique (Règles fixes)")
    parser.add_argument("--dry-run", action="store_true", help="Simuler sans publier dans RabbitMQ")
    parser.add_argument("--watch", action="store_true", help="Exécuter en boucle continue")
    parser.add_argument("--interval", type=float, default=5.0, help="Pause (sec) entre cycles")
    parser.add_argument("--cycles", type=int, default=None, help="Nombre max de cycles en mode --watch")
    args = parser.parse_args()

    agent = StaticAnalystAgent(dry_run=args.dry_run)
    if args.watch:
        agent.watch(interval_sec=args.interval, max_cycles=args.cycles)
    else:
        generated = agent.run_cycle()
        for sample in generated[:5]:
            print("  ->", sample)