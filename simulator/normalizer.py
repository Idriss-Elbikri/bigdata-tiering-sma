import csv
import json
from dataclasses import dataclass
from datetime import datetime
from typing import Dict, Iterator, Any


@dataclass
class NormalizedEvent:
    """Représentation standardisée d'un événement d'accès prêt à être rejoué."""
    event_id: str
    timestamp: datetime
    data_id: str
    operation: str  # "WRITE", "READ", ou "UPDATE"
    category: str
    size_kb: float
    payload: Dict[str, Any]

    def to_api_payload(self) -> Dict[str, Any]:
        """Formate la donnée pour l'endpoint POST /data de FastAPI."""
        return {
            "data_id": self.data_id,
            "payload": self.payload,
            "size_kb": self.size_kb,
            "category": self.category,
        }


class LogNormalizer:
    """
    Lit un fichier CSV brut et produit un flux propre d'objets NormalizedEvent.
    Permet d'isoler le format du fichier source (notre CSV ou un futur dataset externe)
    du reste de la plateforme.
    """

    VALID_OPERATIONS = {"WRITE", "READ", "UPDATE"}

    def stream_events(self, csv_path: str) -> Iterator[NormalizedEvent]:
        with open(csv_path, mode="r", encoding="utf-8") as f:
            reader = csv.DictReader(f)
            for line_num, row in enumerate(reader, start=2):
                try:
                    yield self._normalize_row(row)
                except Exception as exc:
                    print(f"[Normalizer] Ligne {line_num} ignorée ({exc})")

    def _normalize_row(self, row: Dict[str, str]) -> NormalizedEvent:
        data_id = row["data_id"].strip()
        if not data_id:
            raise ValueError("data_id vide")

        operation = row["operation"].strip().upper()
        if operation not in self.VALID_OPERATIONS:
            raise ValueError(f"opération inconnue : {operation}")

        timestamp = datetime.fromisoformat(row["timestamp"].strip())
        size_kb = float(row["size_kb"])
        category = row.get("category", "general").strip() or "general"

        raw_payload = row.get("payload_sample", "{}")
        try:
            payload = json.loads(raw_payload)
        except json.JSONDecodeError:
            payload = {"raw_text": raw_payload}

        return NormalizedEvent(
            event_id=row["event_id"].strip(),
            timestamp=timestamp,
            data_id=data_id,
            operation=operation,
            category=category,
            size_kb=size_kb,
            payload=payload,
        )