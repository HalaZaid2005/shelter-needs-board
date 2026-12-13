import os
from typing import Optional

import httpx
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

NEEDS_BOARD_URL = os.getenv("NEEDS_BOARD_URL", "http://needs-board:8001")
NOTIFICATION_URL = os.getenv("NOTIFICATION_URL", "http://notification-service:8002")

app = FastAPI(title="Shelter Needs Gateway API")


class TransientUpstreamError(Exception):
    pass


class NeedCreate(BaseModel):
    shelter_id: str = Field(..., examples=["Shelter-01"])
    category: str = Field(..., examples=["water"])
    quantity: int = Field(..., gt=0, examples=[200])


class ClaimRequest(BaseModel):
    org_id: str = Field(..., examples=["Org-Alpha"])


class SubscriptionCreate(BaseModel):
    org_id: str = Field(..., examples=["Org-Alpha"])
    category: str = Field(..., examples=["water"])


@retry(
    stop=stop_after_attempt(3),
    wait=wait_exponential(multiplier=0.5, min=0.5, max=2),
    retry=retry_if_exception_type((httpx.RequestError, TransientUpstreamError)),
    reraise=True,
)
async def call_service(method: str, url: str, json_body=None, headers=None, params=None):
    async with httpx.AsyncClient(timeout=2.0) as client:
        resp = await client.request(method, url, json=json_body, headers=headers, params=params)
        if resp.status_code >= 500:
            raise TransientUpstreamError(f"Upstream returned {resp.status_code}")
        return resp


@app.get("/health")
def health():
    return {"status": "ok", "service": "shelter-gateway"}


@app.post("/needs", status_code=201)
async def report_need(
    payload: NeedCreate,
    idempotency_key: str = Header(..., alias="Idempotency-Key", examples=["req-001"]),
):
    try:
        resp = await call_service(
            "POST",
            f"{NEEDS_BOARD_URL}/needs",
            json_body=payload.model_dump(),
            headers={"Idempotency-Key": idempotency_key},
        )
        return JSONResponse(content=resp.json(), status_code=resp.status_code)
    except (httpx.RequestError, TransientUpstreamError) as e:
        raise HTTPException(status_code=503, detail=f"Needs board unavailable: {str(e)}")


@app.get("/needs")
async def get_needs(status: Optional[str] = Query(None), category: Optional[str] = Query(None)):
    params = {}
    if status:
        params["status"] = status
    if category:
        params["category"] = category
    try:
        resp = await call_service("GET", f"{NEEDS_BOARD_URL}/needs", params=params)
        return JSONResponse(content=resp.json(), status_code=resp.status_code)
    except (httpx.RequestError, TransientUpstreamError) as e:
        raise HTTPException(status_code=503, detail=f"Needs board unavailable: {str(e)}")


@app.post("/needs/{need_id}/claim")
async def claim_need(need_id: int, payload: ClaimRequest):
    try:
        resp = await call_service(
            "POST",
            f"{NEEDS_BOARD_URL}/needs/{need_id}/claim",
            json_body=payload.model_dump(),
        )
        if resp.status_code >= 400:
            raise HTTPException(status_code=resp.status_code, detail=resp.json().get("detail"))
        return resp.json()
    except (httpx.RequestError, TransientUpstreamError) as e:
        raise HTTPException(status_code=503, detail=f"Needs board unavailable: {str(e)}")


@app.post("/subscriptions", status_code=201)
async def subscribe(payload: SubscriptionCreate):
    try:
        resp = await call_service(
            "POST",
            f"{NOTIFICATION_URL}/subscriptions",
            json_body=payload.model_dump(),
        )
        return JSONResponse(content=resp.json(), status_code=resp.status_code)
    except (httpx.RequestError, TransientUpstreamError) as e:
        raise HTTPException(status_code=503, detail=f"Notification service unavailable: {str(e)}")


@app.get("/notifications")
async def get_notifications(org_id: Optional[str] = Query(None)):
    params = {"org_id": org_id} if org_id else None
    try:
        resp = await call_service("GET", f"{NOTIFICATION_URL}/notifications", params=params)
        return JSONResponse(content=resp.json(), status_code=resp.status_code)
    except (httpx.RequestError, TransientUpstreamError) as e:
        raise HTTPException(status_code=503, detail=f"Notification service unavailable: {str(e)}")