import argparse
import json
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import joblib
import pandas as pd
import pika

from backend.app.config import settings
from backend.app.storage.base import DataMetadata, MigrationStatus, StorageTier
from backend.app.storage.warm_pg import WarmPostgresStorage

MIGRATION_QUEUE = "migration_orders"
DEFAULT_MODEL_PATH = "backend/app/ml/tier_predictor.joblib"


class DynamicAnalystAgent:
    """
    Agent Analyste (Mode Dynamique / IA) :
    Utilise le modèle RandomForestClassifier entraîné pour prédire le niveau optimal
    (hot / warm / archive) de chaque donnée et publie les ordres de migration
    dans la file RabbitMQ `migration_orders` avec le même contrat que analyst_static.py.
    """

    def __init__(
        self,
        model_path: str = DEFAULT_MODEL_PATH,
        min_confidence: float = 0.45,
        dry_run: bool = False,
    ) -> None:
        self.model_path = model_path
        self.min_confidence = min_confidence
        self.dry_run = dry_run

        artifact = joblib.load(model_path)
        self.model = artifact["model"]
        self.feature_columns: List[str] = artifact["feature_columns"]
        self.pg = WarmPostgresStorage()

    def _extract_features(self, meta: DataMetadata, now: datetime) -> pd.DataFrame:
        last_acc = meta.last_accessed_at
        if last_acc.tzinfo is None:
            last_acc = last_acc.replace(tzinfo=timezone.utc)
        created_at = meta.created_at
        if created_at.tzinfo is None:
            created_at = created_at.replace(tzinfo=timezone.utc)

        idle_sec = max(0.0, (now - last_acc).total_seconds())
        age_min = max((now - created_at).total_seconds() / 60.0, 1.0)
        access_rate_per_min = meta.access_count / age_min

        row: Dict[str, Any] = {col: 0 for col in self.feature_columns}
        row["access_count"] = meta.access_count
        row["idle_sec"] = round(idle_sec, 2)
        row["size_kb"] = meta.size_kb
        row["access_rate_per_min"] = round(access_rate_per_min, 4)

        cat_col = f"category_{meta.category}"
        if cat_col in row:
            row[cat_col] = 1

        return pd.DataFrame([row], columns=self.feature_columns)

    def evaluate_item(self, meta: DataMetadata, now: datetime) -> Optional[Dict[str, Any]]:
        if meta.status == MigrationStatus.MIGRATING:
            return None

        features = self._extract_features(meta, now)
        probs = self.model.predict_proba(features)[0]
        best_idx = int(probs.argmax())
        predicted_tier_str = str(self.model.classes_[best_idx])
        confidence = float(probs[best_idx])

        target_tier = StorageTier(predicted_tier_str)
        if target_tier == meta.tier or confidence < self.min_confidence:
            return None

        last_acc = meta.last_accessed_at
        if last_acc.tzinfo is None:
            last_acc = last_acc.replace(tzinfo=timezone.utc)
        idle_sec = max(0.0, (now - last_acc).total_seconds())

        tier_rank = {StorageTier.ARCHIVE: 0, StorageTier.WARM: 1, StorageTier.HOT: 2}
        action = "PROMOTE" if tier_rank[target_tier] > tier_rank[meta.tier] else "DEMOTE"

        return {
            "data_id": meta.data_id,
            "action": action,
            "source_tier": meta.tier.value,
            "target_tier": target_tier.value,
            "reason": (
                f"Prédiction ML -> {target_tier.value} "
                f"(conf={confidence:.2f}, hits={meta.access_count}, idle={idle_sec:.1f}s)"
            ),
            "metrics": {
                "access_count": meta.access_count,
                "idle_sec": round(idle_sec, 2),
                "size_kb": meta.size_kb,
                "ml_confidence": round(confidence, 4),
            },
            "requested_by": "analyst_dynamic",
            "timestamp": now.isoformat(),
        }

    def run_cycle(self) -> List[Dict[str, Any]]:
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
            f"[AnalystDynamic] Analysé={len(all_meta)} | Ordres={len(orders)} "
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
        print(f"[AnalystDynamic] Démarrage surveillance ML (intervalle={interval_sec}s)...")
        while max_cycles is None or cycle < max_cycles:
            cycle += 1
            self.run_cycle()
            if max_cycles is None or cycle < max_cycles:
                time.sleep(interval_sec)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Agent Analyste Dynamique (ML RandomForest)")
    parser.add_argument("--model", default=DEFAULT_MODEL_PATH, help="Chemin du modèle .joblib")
    parser.add_argument("--min-conf", type=float, default=0.45, help="Confiance minimale pour migrer")
    parser.add_argument("--dry-run", action="store_true", help="Simuler sans publier dans RabbitMQ")
    parser.add_argument("--watch", action="store_true", help="Exécuter en boucle continue")
    parser.add_argument("--interval", type=float, default=5.0, help="Pause (sec) entre cycles")
    parser.add_argument("--cycles", type=int, default=None, help="Nombre max de cycles en mode --watch")
    args = parser.parse_args()

    agent = DynamicAnalystAgent(
        model_path=args.model,
        min_confidence=args.min_conf,
        dry_run=args.dry_run,
    )
    if args.watch:
        agent.watch(interval_sec=args.interval, max_cycles=args.cycles)
    else:
        generated = agent.run_cycle()
        for sample in generated[:5]:
            print("  ->", sample)