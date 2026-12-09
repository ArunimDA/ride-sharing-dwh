import json
import os
from typing import Optional
from fastapi import FastAPI, Header, HTTPException, Query

app = FastAPI(title="Finance ERP & Payment Gateway Settlement API", version="1.0")

API_KEY = os.getenv("ERP_API_KEY", "fin_erp_secret_key_2026")
DATA_PATH = "/app/data/erp_settlements.json"


def load_records():
    with open(DATA_PATH, "r", encoding="utf-8") as f:
        return json.load(f)


@app.get("/health")
def health_check():
    return {"status": "ok", "service": "finance-erp-api"}


@app.get("/api/v1/settlements")
def get_settlements(
    page: int = Query(1, ge=1),
    limit: int = Query(500, ge=1, le=2000),
    updated_after: Optional[str] = Query(None, description="ISO timestamp filter e.g. 2026-11-20T00:00:00"),
    x_api_key: Optional[str] = Header(None)
):
    if x_api_key != API_KEY:
        raise HTTPException(status_code=401, detail="Invalid or missing X-API-Key")

    records = load_records()

    if updated_after:
        records = [r for r in records if r.get("updated_at", "") > updated_after]

    total = len(records)
    start = (page - 1) * limit
    end = start + limit
    sliced = records[start:end]

    return {
        "status": "success",
        "page": page,
        "limit": limit,
        "total_records": total,
        "has_more": end < total,
        "data": sliced
    }