from typing import Any, Dict, List
from app.messaging.bus import EventBus
from app.storage.manager import StorageManager


class ObserverAgent:
    def __init__(
        self,
        manager: StorageManager,
        bus: EventBus,
        threshold_ratio: float = 0.8,
    ) -> None:
        self.manager = manager
        self.bus = bus
        self.threshold_ratio = threshold_ratio

    def inspect(self) -> Dict[str, Any]:
        stats = self.manager.get_stats()
        alerts: List[Dict[str, Any]] = []

        for tier_name, info in stats.get("tiers", {}).items():
            usage = float(info.get("usage_mb", 0.0) or 0.0)
            capacity = info.get("capacity_mb")
            if capacity and float(capacity) > 0:
                ratio = usage / float(capacity)
                if ratio >= self.threshold_ratio:
                    alerts.append(
                        {
                            "tier": tier_name,
                            "usage_mb": usage,
                            "capacity_mb": float(capacity),
                            "ratio": round(ratio, 4),
                        }
                    )

        report = {"stats": stats, "alerts": alerts}
        self.bus.publish("observer.report", report)
        return report
