import os
from collections import defaultdict
from datetime import datetime
from typing import Any, Dict, List

import joblib
import pandas as pd
from sklearn.ensemble import RandomForestClassifier
from sklearn.metrics import classification_report
from sklearn.model_selection import train_test_split

DEFAULT_CSV_PATH = "data/raw_access_logs.csv"
DEFAULT_MODEL_PATH = "backend/app/ml/tier_predictor.joblib"


def _assign_optimal_tier(future_hits: int, size_kb: float) -> str:
    """
    Étiquette cible (ground truth) basée sur la fréquence d'accès FUTURE :
    - 'hot'     : très sollicité prochainement (ou souvent consulté et léger)
    - 'warm'    : activité modérée
    - 'archive' : très peu ou plus du tout consulté prochainement
    """
    if future_hits >= 5 or (future_hits >= 3 and size_kb < 100.0):
        return "hot"
    if future_hits >= 1:
        return "warm"
    return "archive"


def build_training_dataset(
    csv_path: str = DEFAULT_CSV_PATH,
    window_events: int = 300,
    horizon_events: int = 300,
    step_events: int = 150,
) -> pd.DataFrame:
    """
    Découpe le journal d'accès en fenêtres glissantes :
    - Fenêtre passée [start, mid] : sert à calculer les features (access_count, idle_sec, size_kb, category)
    - Fenêtre future [mid, end]   : sert à mesurer l'activité réelle future et étiqueter le tier optimal
    """
    df = pd.read_csv(csv_path)
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True)

    rows: List[Dict[str, Any]] = []
    n = len(df)

    for start in range(0, n - window_events - horizon_events + 1, step_events):
        mid = start + window_events
        end = mid + horizon_events

        past = df.iloc[start:mid]
        future = df.iloc[mid:end]
        snapshot_time: datetime = past["ts"].iloc[-1]

        # Comptage des accès futurs par ressource
        future_counts = future["data_id"].value_counts().to_dict()

        # Caractéristiques passées par ressource
        grouped = past.groupby("data_id")
        for data_id, group in grouped:
            access_count = int(len(group))
            last_ts = group["ts"].iloc[-1]
            idle_sec = max(0.0, (snapshot_time - last_ts).total_seconds())
            size_kb = float(group["size_kb"].iloc[-1])
            category = str(group["category"].iloc[-1])

            # Fréquence relative (accès par minute simulée)
            window_span_min = max(
                (snapshot_time - past["ts"].iloc[0]).total_seconds() / 60.0, 1.0
            )
            access_rate_per_min = access_count / window_span_min

            future_hits = int(future_counts.get(data_id, 0))
            target_tier = _assign_optimal_tier(future_hits, size_kb)

            rows.append(
                {
                    "access_count": access_count,
                    "idle_sec": round(idle_sec, 2),
                    "size_kb": round(size_kb, 2),
                    "access_rate_per_min": round(access_rate_per_min, 4),
                    "category": category,
                    "target_tier": target_tier,
                }
            )

    return pd.DataFrame(rows)


def train_and_save(
    csv_path: str = DEFAULT_CSV_PATH,
    model_path: str = DEFAULT_MODEL_PATH,
) -> None:
    print(f"[ML] Construction du dataset d'entraînement depuis {csv_path}...")
    dataset = build_training_dataset(csv_path)
    print(f"[ML] Échantillons générés : {len(dataset)}")
    print("[ML] Répartition des classes cibles :")
    print(dataset["target_tier"].value_counts().to_string())

    # Encodage one-hot de la catégorie
    feature_cols_num = ["access_count", "idle_sec", "size_kb", "access_rate_per_min"]
    X = pd.get_dummies(dataset[feature_cols_num + ["category"]], columns=["category"])
    y = dataset["target_tier"]

    X_train, X_test, y_train, y_test = train_test_split(
        X, y, test_size=0.2, random_state=42, stratify=y
    )

    model = RandomForestClassifier(
        n_estimators=150,
        max_depth=10,
        class_weight="balanced",
        random_state=42,
    )
    model.fit(X_train, y_train)

    y_pred = model.predict(X_test)
    print("\n=== Rapport d'évaluation (jeu de test) ===")
    print(classification_report(y_test, y_pred))

    artifact = {
        "model": model,
        "feature_columns": list(X.columns),
        "numeric_features": feature_cols_num,
        "classes": list(model.classes_),
    }

    os.makedirs(os.path.dirname(model_path), exist_ok=True)
    joblib.dump(artifact, model_path)
    print(f"[ML] Modèle sauvegardé : {model_path}")


if __name__ == "__main__":
    train_and_save()