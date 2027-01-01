import csv
import json
import os
from datetime import datetime, timezone
from typing import Any, Dict, List

import pandas as pd

from backend.app.agents.analyst_dynamic import DynamicAnalystAgent
from backend.app.agents.analyst_static import StaticAnalystAgent
from backend.app.storage.base import DataMetadata, MigrationStatus, StorageTier

# Latences estimées par niveau (ms) pour la simulation comparative
TIER_LATENCY_MS = {
    StorageTier.HOT: 2.0,
    StorageTier.WARM: 18.0,
    StorageTier.ARCHIVE: 85.0,
}

DEFAULT_CSV = "data/raw_access_logs.csv"
RESULTS_DIR = "benchmark/results"


def _make_agent_no_pg(mode: str):
    """Instancie l'agent sans ouvrir de connexion PostgreSQL (simulation hors-ligne)."""
    if mode == "static":
        agent = StaticAnalystAgent.__new__(StaticAnalystAgent)
        agent.hot_min_access = 4
        agent.hot_max_idle_sec = 30.0
        agent.warm_min_access = 2
        agent.warm_max_idle_sec = 90.0
        agent.large_object_kb = 500.0
        agent.dry_run = True
        return agent

    if mode == "dynamic":
        import joblib

        artifact = joblib.load("backend/app/ml/tier_predictor.joblib")
        agent = DynamicAnalystAgent.__new__(DynamicAnalystAgent)
        agent.model = artifact["model"]
        agent.feature_columns = artifact["feature_columns"]
        agent.min_confidence = 0.45
        agent.dry_run = True
        return agent

    raise ValueError(f"Mode inconnu : {mode}")


def simulate_mode(df: pd.DataFrame, mode: str, eval_every: int = 200) -> Dict[str, Any]:
    """
    Rejoue chronologiquement le dataset en mémoire avec l'agent choisi.
    Mesure : latence simulée moyenne, taux de hit HOT, nombre de migrations.
    """
    agent = _make_agent_no_pg(mode)
    metadata_store: Dict[str, DataMetadata] = {}

    total_reads = 0
    hot_hits = 0
    warm_hits = 0
    archive_hits = 0
    total_latency_ms = 0.0
    promotes = 0
    demotes = 0

    window_metrics: List[Dict[str, Any]] = []
    win_reads = 0
    win_hot = 0
    win_lat = 0.0
    win_migrations = 0

    for idx, row in enumerate(df.itertuples(index=False), start=1):
        ts = row.ts.to_pydatetime()
        data_id = str(row.data_id)
        op = str(row.operation)
        size_kb = float(row.size_kb)
        category = str(row.category)

        if data_id not in metadata_store:
            metadata_store[data_id] = DataMetadata(
                data_id=data_id,
                tier=StorageTier.HOT,
                status=MigrationStatus.STABLE,
                size_kb=size_kb,
                category=category,
                access_count=1,
                created_at=ts,
                last_accessed_at=ts,
            )
        else:
            meta = metadata_store[data_id]
            meta.access_count += 1
            meta.last_accessed_at = ts

            if op == "READ":
                total_reads += 1
                win_reads += 1
                lat = TIER_LATENCY_MS[meta.tier]
                total_latency_ms += lat
                win_lat += lat

                if meta.tier == StorageTier.HOT:
                    hot_hits += 1
                    win_hot += 1
                elif meta.tier == StorageTier.WARM:
                    warm_hits += 1
                else:
                    archive_hits += 1

        # Cycle d'évaluation de l'agent tous les `eval_every` événements
        if idx % eval_every == 0:
            for data_id_k, meta in metadata_store.items():
                order = agent.evaluate_item(meta, ts)
                if order:
                    meta.tier = StorageTier(order["target_tier"])
                    if order["action"] == "PROMOTE":
                        promotes += 1
                    else:
                        demotes += 1
                    win_migrations += 1

            window_metrics.append(
                {
                    "mode": mode,
                    "event_index": idx,
                    "hot_hit_rate_pct": round((win_hot / win_reads * 100.0) if win_reads else 0.0, 2),
                    "avg_latency_ms": round((win_lat / win_reads) if win_reads else 0.0, 2),
                    "migrations_in_window": win_migrations,
                }
            )
            win_reads = 0
            win_hot = 0
            win_lat = 0.0
            win_migrations = 0

    return {
        "mode": mode,
        "total_reads": total_reads,
        "hot_hit_rate_pct": round((hot_hits / total_reads * 100.0) if total_reads else 0.0, 2),
        "warm_hits": warm_hits,
        "archive_hits": archive_hits,
        "avg_latency_ms": round((total_latency_ms / total_reads) if total_reads else 0.0, 2),
        "total_migrations": promotes + demotes,
        "promotes": promotes,
        "demotes": demotes,
        "windows": window_metrics,
    }


def run_benchmark(csv_path: str = DEFAULT_CSV, eval_every: int = 200) -> None:
    os.makedirs(RESULTS_DIR, exist_ok=True)
    df = pd.read_csv(csv_path)
    df["ts"] = pd.to_datetime(df["timestamp"], utc=True)

    static_res = simulate_mode(df, "static", eval_every=eval_every)
    dynamic_res = simulate_mode(df, "dynamic", eval_every=eval_every)

    # Sauvegarde JSON du résumé global
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "dataset": csv_path,
        "events": len(df),
        "eval_every_events": eval_every,
        "static": {k: v for k, v in static_res.items() if k != "windows"},
        "dynamic": {k: v for k, v in dynamic_res.items() if k != "windows"},
    }
    json_path = os.path.join(RESULTS_DIR, "summary.json")
    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    # Sauvegarde CSV par fenêtre (utile pour graphiques et rapport)
    csv_out = os.path.join(RESULTS_DIR, "windows_comparison.csv")
    all_windows = static_res["windows"] + dynamic_res["windows"]
    with open(csv_out, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(
            f,
            fieldnames=["mode", "event_index", "hot_hit_rate_pct", "avg_latency_ms", "migrations_in_window"],
        )
        writer.writeheader()
        writer.writerows(all_windows)

    print("\n=== Benchmark comparatif : Statique vs Dynamique (ML) ===")
    print(f"{'Métrique':<24} | {'Statique':>12} | {'Dynamique (ML)':>14}")
    print("-" * 58)
    print(f"{'Lectures évaluées':<24} | {static_res['total_reads']:>12} | {dynamic_res['total_reads']:>14}")
    print(f"{'Taux Hit HOT (%)':<24} | {static_res['hot_hit_rate_pct']:>11}% | {dynamic_res['hot_hit_rate_pct']:>13}%")
    print(f"{'Latence moy. (ms)':<24} | {static_res['avg_latency_ms']:>12} | {dynamic_res['avg_latency_ms']:>14}")
    print(f"{'Migrations totales':<24} | {static_res['total_migrations']:>12} | {dynamic_res['total_migrations']:>14}")
    print(f"{'  - PROMOTE':<24} | {static_res['promotes']:>12} | {dynamic_res['promotes']:>14}")
    print(f"{'  - DEMOTE':<24} | {static_res['demotes']:>12} | {dynamic_res['demotes']:>14}")
    print(f"\nFichiers exportés : {json_path} et {csv_out}")

    # Génération optionnelle de graphiques si matplotlib est installé
    try:
        import matplotlib.pyplot as plt

        st_df = pd.DataFrame(static_res["windows"])
        dy_df = pd.DataFrame(dynamic_res["windows"])

        plt.figure(figsize=(9, 4.5))
        plt.plot(st_df["event_index"], st_df["avg_latency_ms"], marker="o", label="Statique (règles fixes)")
        plt.plot(dy_df["event_index"], dy_df["avg_latency_ms"], marker="s", label="Dynamique (ML RandomForest)")
        plt.axvline(len(df) // 2, color="red", linestyle="--", alpha=0.6, label="Bascule de tendance (1500)")
        plt.title("Latence moyenne simulée : Statique vs Dynamique (ML)")
        plt.xlabel("Événement")
        plt.ylabel("Latence moyenne (ms)")
        plt.legend()
        plt.grid(alpha=0.3)
        plt.tight_layout()
        chart_path = os.path.join(RESULTS_DIR, "latency_comparison.png")
        plt.savefig(chart_path, dpi=150)
        plt.close()
        print(f"Graphique généré : {chart_path}")
    except ImportError:
        print("Note : installe matplotlib (`pip install matplotlib`) pour générer le graphique PNG.")


if __name__ == "__main__":
    run_benchmark()