import csv
import json
import os
import random
from datetime import datetime, timedelta, timezone

# Graine fixe pour que Membre A et Membre B obtiennent exactement le même dataset
RANDOM_SEED = 42


def generate_raw_dataset(
    output_path: str = "data/raw_access_logs.csv",
    num_resources: int = 250,
    num_events: int = 3000,
) -> None:
    """
    Génère un journal d'accès réaliste (CSV) combinant :
    - Une distribution asymétrique (80/20) des accès
    - Des tailles variées selon la catégorie de donnée
    - Un changement de tendance à mi-parcours (données qui refroidissent / réchauffent)
    """
    random.seed(RANDOM_SEED)
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    categories = [
        ("auth_session", 2.0, 15.0),      # Petits objets rapides (2 à 15 Ko)
        ("api_transaction", 10.0, 80.0),  # Taille moyenne (10 à 80 Ko)
        ("analytics_report", 150.0, 900.0),  # Gros fichiers (150 à 900 Ko)
        ("audit_archive", 500.0, 2048.0), # Archives lourdes (0.5 à 2 Mo)
    ]

    # Création du catalogue de ressources uniques
    resources = []
    for i in range(1, num_resources + 1):
        cat_name, min_kb, max_kb = random.choices(
            categories, weights=[0.35, 0.35, 0.20, 0.10], k=1
        )[0]
        resources.append(
            {
                "resource_id": f"res_{i:04d}",
                "category": cat_name,
                "size_kb": round(random.uniform(min_kb, max_kb), 2),
            }
        )

    # Répartition initiale des poids d'accès (Hot / Warm / Cold)
    hot_pool = resources[:40]
    warm_pool = resources[40:120]
    cold_pool = resources[120:]

    current_time = datetime(2026, 12, 1, 8, 0, 0, tzinfo=timezone.utc)
    seen_resources = set()

    with open(output_path, mode="w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=[
                "event_id",
                "timestamp",
                "data_id",
                "operation",
                "category",
                "size_kb",
                "payload_sample",
            ],
        )
        writer.writeheader()

        for idx in range(1, num_events + 1):
            # À mi-parcours (événement 1500), bascule de tendance :
            # une partie des ressources froides devient soudainement très consultée
            if idx == num_events // 2:
                hot_pool, cold_pool = cold_pool[:40], hot_pool + cold_pool[40:]

            # Choix de la ressource selon la loi 70% Hot / 22% Warm / 8% Cold
            roll = random.random()
            if roll < 0.70:
                res = random.choice(hot_pool)
            elif roll < 0.92:
                res = random.choice(warm_pool)
            else:
                res = random.choice(cold_pool)

            data_id = res["resource_id"]
            if data_id not in seen_resources:
                operation = "WRITE"
                seen_resources.add(data_id)
            else:
                operation = "READ" if random.random() < 0.85 else "UPDATE"

            # Avance chronologique réaliste (entre 1 et 15 secondes par événement)
            current_time += timedelta(seconds=random.randint(1, 15))

            payload = json.dumps(
                {
                    "resource": data_id,
                    "category": res["category"],
                    "seq": idx,
                    "status": "OK",
                }
            )

            writer.writerow(
                {
                    "event_id": f"evt_{idx:05d}",
                    "timestamp": current_time.isoformat(),
                    "data_id": data_id,
                    "operation": operation,
                    "category": res["category"],
                    "size_kb": res["size_kb"],
                    "payload_sample": payload,
                }
            )

    print(f"Dataset généré avec succès : {output_path}")
    print(f"- Événements totaux : {num_events}")
    print(f"- Ressources uniques : {len(seen_resources)}")


if __name__ == "__main__":
    generate_raw_dataset()