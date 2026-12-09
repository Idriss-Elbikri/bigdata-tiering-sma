import argparse
import time
from typing import Optional
import requests

from simulator.normalizer import LogNormalizer, NormalizedEvent


class DatasetReplayer:
    """
    Rejoue chronologiquement les événements normalisés vers l'API FastAPI.
    - WRITE / UPDATE -> POST {api_url}/data
    - READ           -> GET  {api_url}/data/{data_id}
    """

    def __init__(
        self,
        api_url: str = "http://127.0.0.1:8000",
        speed_factor: float = 100.0,
        max_delay_sec: float = 0.05,
        dry_run: bool = False,
    ) -> None:
        self.api_url = api_url.rstrip("/")
        self.speed_factor = max(speed_factor, 1.0)
        self.max_delay_sec = max_delay_sec
        self.dry_run = dry_run
        self.session = requests.Session()

    def replay(self, csv_path: str, limit: Optional[int] = None) -> None:
        normalizer = LogNormalizer()
        prev_ts = None

        stats = {
            "total": 0,
            "writes": 0,
            "reads": 0,
            "updates": 0,
            "errors": 0,
        }
        latencies_ms = []
        start_wall = time.perf_counter()

        for event in normalizer.stream_events(csv_path):
            if limit and stats["total"] >= limit:
                break

            # Respecte l'espacement relatif entre événements (accéléré par speed_factor)
            if prev_ts is not None:
                delta_sec = (event.timestamp - prev_ts).total_seconds()
                if delta_sec > 0:
                    sleep_time = min(delta_sec / self.speed_factor, self.max_delay_sec)
                    time.sleep(sleep_time)
            prev_ts = event.timestamp

            t0 = time.perf_counter()
            ok = self._dispatch_event(event)
            elapsed_ms = (time.perf_counter() - t0) * 1000.0

            stats["total"] += 1
            if ok:
                latencies_ms.append(elapsed_ms)
                if event.operation == "WRITE":
                    stats["writes"] += 1
                elif event.operation == "READ":
                    stats["reads"] += 1
                elif event.operation == "UPDATE":
                    stats["updates"] += 1
            else:
                stats["errors"] += 1

            if stats["total"] % 250 == 0:
                print(
                    f"[Replay] {stats['total']} événements traités "
                    f"(W:{stats['writes']} R:{stats['reads']} U:{stats['updates']} Err:{stats['errors']})"
                )

        total_duration = time.perf_counter() - start_wall
        avg_latency = sum(latencies_ms) / len(latencies_ms) if latencies_ms else 0.0

        print("\n=== Bilan du rejeu ===")
        print(f"Mode           : {'DRY-RUN (simulation locale)' if self.dry_run else self.api_url}")
        print(f"Total traité   : {stats['total']} (WRITE={stats['writes']}, READ={stats['reads']}, UPDATE={stats['updates']})")
        print(f"Erreurs        : {stats['errors']}")
        print(f"Durée totale   : {total_duration:.2f} s")
        print(f"Latence moyenne: {avg_latency:.2f} ms / requête")

    def _dispatch_event(self, event: NormalizedEvent) -> bool:
        if self.dry_run:
            return True

        try:
            if event.operation in ("WRITE", "UPDATE"):
                resp = self.session.post(
                    f"{self.api_url}/data",
                    json=event.to_api_payload(),
                    timeout=5.0,
                )
            else:  # READ
                resp = self.session.get(
                    f"{self.api_url}/data/{event.data_id}",
                    timeout=5.0,
                )
            return 200 <= resp.status_code < 300
        except requests.RequestException as exc:
            if stats_err := getattr(self, "_err_printed", 0) < 3:
                print(f"[Replay] Erreur réseau sur {event.event_id} ({event.operation}): {exc}")
                self._err_printed = stats_err + 1
            return False


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Rejeu du dataset d'accès vers l'API de stockage.")
    parser.add_argument("--csv", default="data/raw_access_logs.csv", help="Chemin du fichier CSV")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="URL de base de l'API FastAPI")
    parser.add_argument("--speed", type=float, default=200.0, help="Facteur d'accélération temporelle")
    parser.add_argument("--max-delay", type=float, default=0.01, help="Pause max (sec) entre 2 événements")
    parser.add_argument("--limit", type=int, default=None, help="Limiter à N événements")
    parser.add_argument("--dry-run", action="store_true", help="Simuler sans appeler l'API HTTP")
    args = parser.parse_args()

    replayer = DatasetReplayer(
        api_url=args.url,
        speed_factor=args.speed,
        max_delay_sec=args.max_delay,
        dry_run=args.dry_run,
    )
    replayer.replay(csv_path=args.csv, limit=args.limit)