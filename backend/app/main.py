from typing import Any, Optional
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from backend.app.storage.base import StorageTier
from backend.app.storage.manager import StorageManager

app = FastAPI(title="Big Data Multi-Tier Storage API", version="0.1.0")
manager = StorageManager()


class WriteDataRequest(BaseModel):
    data_id: str = Field(..., min_length=1)
    payload: Any
    tier: StorageTier = Field(default=StorageTier.HOT)


@app.get("/health")
def health_check() -> dict:
    return {"status": "ok"}


@app.post("/data")
def write_data(req: WriteDataRequest) -> dict:
    try:
        item = manager.put_item(data_id=req.data_id, payload=req.payload, tier=req.tier)
        return {
            "status": "stored",
            "data_id": item.metadata.data_id,
            "tier": item.metadata.tier.value,
            "metadata": item.metadata.model_dump(),
        }
    except Exception as exc:
        raise HTTPException(status_code=500, detail=str(exc)) from exc


@app.get("/data/{data_id}")
def read_data(data_id: str) -> dict:
    item = manager.get_item(data_id=data_id)
    if item is None:
        raise HTTPException(status_code=404, detail=f"Donnée '{data_id}' introuvable.")
    return {
        "metadata": item.metadata.model_dump(),
        "payload": item.payload,
    }


@app.get("/stats")
def get_stats() -> dict:
    return manager.get_stats()
