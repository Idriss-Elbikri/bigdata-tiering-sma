import json
from typing import Any, Dict, List, Optional
import pika

from app.config import settings


class EventBus:
    def __init__(self, queue_name: str = "tiering.events") -> None:
        self.queue_name = queue_name
        self._memory_events: List[Dict[str, Any]] = []

    def _connection(self) -> Optional[pika.BlockingConnection]:
        try:
            credentials = pika.PlainCredentials(
                getattr(settings, "RABBITMQ_USER", "guest"),
                getattr(settings, "RABBITMQ_PASSWORD", "guest"),
            )
            params = pika.ConnectionParameters(
                host=getattr(settings, "RABBITMQ_HOST", "localhost"),
                port=int(getattr(settings, "RABBITMQ_PORT", 5672)),
                credentials=credentials,
                connection_attempts=2,
                retry_delay=0.5,
            )
            return pika.BlockingConnection(params)
        except Exception:
            return None

    def publish(self, event_type: str, payload: Dict[str, Any]) -> bool:
        message = {"event_type": event_type, "payload": payload}
        self._memory_events.append(message)
        conn = self._connection()
        if conn is None:
            return True
        try:
            channel = conn.channel()
            channel.queue_declare(queue=self.queue_name, durable=True)
            channel.basic_publish(
                exchange="",
                routing_key=self.queue_name,
                body=json.dumps(message, ensure_ascii=False).encode("utf-8"),
                properties=pika.BasicProperties(delivery_mode=2),
            )
            conn.close()
            return True
        except Exception:
            return True

    def recent_events(self, limit: int = 20) -> List[Dict[str, Any]]:
        return self._memory_events[-limit:]
