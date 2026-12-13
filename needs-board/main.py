import json
import os
from contextlib import asynccontextmanager
from typing import Optional

import pika
import psycopg2
from fastapi import FastAPI, Header, HTTPException, Query
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

DATABASE_URL = os.getenv("DATABASE_URL")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
QUEUE_NAME = "needs_events"


def get_conn():
    return psycopg2.connect(DATABASE_URL)


def init_db():
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS needs (
                        id SERIAL PRIMARY KEY,
                        shelter_id TEXT NOT NULL,
                        category TEXT NOT NULL,
                        quantity INT NOT NULL CHECK (quantity > 0),
                        status TEXT NOT NULL DEFAULT 'OPEN',
                        claimed_by TEXT,
                        version INT NOT NULL DEFAULT 1,
                        created_at TIMESTAMP DEFAULT NOW()
                    );
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS idempotency_keys (
                        key TEXT PRIMARY KEY,
                        response_json TEXT NOT NULL,
                        status_code INT NOT NULL,
                        created_at TIMESTAMP DEFAULT NOW()
                    );
                """)
    finally:
        conn.close()


def publish_event(event: dict):
    try:
        params = pika.ConnectionParameters(host=RABBITMQ_HOST, socket_timeout=2)
        connection = pika.BlockingConnection(params)
        channel = connection.channel()
        channel.queue_declare(queue=QUEUE_NAME, durable=True)
        channel.basic_publish(
            exchange="",
            routing_key=QUEUE_NAME,
            body=json.dumps(event),
            properties=pika.BasicProperties(delivery_mode=2),  # رسالة محفوظة لا تضيع
        )
        connection.close()
    except Exception as e:
        print(f"[WARNING] Failed to publish event to RabbitMQ: {e}")


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    yield


app = FastAPI(title="Needs Board Service", lifespan=lifespan)


class NeedCreate(BaseModel):
    shelter_id: str = Field(..., examples=["Shelter-01"])
    category: str = Field(..., examples=["water"])  # water, food, hygiene
    quantity: int = Field(..., gt=0, examples=[200])


class ClaimRequest(BaseModel):
    org_id: str = Field(..., examples=["Org-Alpha"])


@app.get("/health")
def health():
    return {"status": "ok", "service": "needs-board"}


@app.post("/needs", status_code=201)
def create_need(
    payload: NeedCreate,
    idempotency_key: str = Header(..., alias="Idempotency-Key"),
):
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                # قفل مؤقت على مستوى المعاملة لمنع تكرار نفس المفتاح في نفس اللحظة
                cur.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (idempotency_key,))
                cur.execute(
                    "SELECT response_json, status_code FROM idempotency_keys WHERE key = %s",
                    (idempotency_key,),
                )
                existing = cur.fetchone()
                if existing:
                    return JSONResponse(
                        content=json.loads(existing[0]), status_code=existing[1]
                    )

                cur.execute(
                    """
                    INSERT INTO needs (shelter_id, category, quantity)
                    VALUES (%s, %s, %s)
                    RETURNING id, shelter_id, category, quantity, status, claimed_by, version
                    """,
                    (payload.shelter_id, payload.category.lower(), payload.quantity),
                )
                row = cur.fetchone()
                result = {
                    "id": row[0],
                    "shelter_id": row[1],
                    "category": row[2],
                    "quantity": row[3],
                    "status": row[4],
                    "claimed_by": row[5],
                    "version": row[6],
                }

                cur.execute(
                    "INSERT INTO idempotency_keys (key, response_json, status_code) VALUES (%s, %s, %s)",
                    (idempotency_key, json.dumps(result), 201),
                )
    finally:
        conn.close()

    # نشر الحدث بشكل غير متزامن عبر RabbitMQ
    publish_event(
        {
            "event": "need.created",
            "need_id": result["id"],
            "shelter_id": result["shelter_id"],
            "category": result["category"],
            "quantity": result["quantity"],
        }
    )
    return result


@app.get("/needs")
def list_needs(
    status: Optional[str] = Query(default=None),
    category: Optional[str] = Query(default=None),
):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            query = "SELECT id, shelter_id, category, quantity, status, claimed_by, version FROM needs WHERE 1=1"
            params = []
            if status:
                query += " AND status = %s"
                params.append(status.upper())
            if category:
                query += " AND category = %s"
                params.append(category.lower())
            query += " ORDER BY id DESC"
            cur.execute(query, params)
            rows = cur.fetchall()
            return [
                {
                    "id": r[0],
                    "shelter_id": r[1],
                    "category": r[2],
                    "quantity": r[3],
                    "status": r[4],
                    "claimed_by": r[5],
                    "version": r[6],
                }
                for r in rows
            ]
    finally:
        conn.close()


@app.post("/needs/{need_id}/claim")
def claim_need(need_id: int, payload: ClaimRequest):
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                # تحديث ذري يمنع منظمتين من حجز نفس الاحتياج في نفس اللحظة
                cur.execute(
                    """
                    UPDATE needs
                    SET status = 'CLAIMED', claimed_by = %s, version = version + 1
                    WHERE id = %s AND status = 'OPEN'
                    RETURNING id, shelter_id, category, quantity, status, claimed_by, version
                    """,
                    (payload.org_id, need_id),
                )
                row = cur.fetchone()
                if not row:
                    cur.execute("SELECT id FROM needs WHERE id = %s", (need_id,))
                    if not cur.fetchone():
                        raise HTTPException(status_code=404, detail="Need not found")
                    raise HTTPException(
                        status_code=409,
                        detail="Conflict: This need was already claimed by another organization",
                    )

                result = {
                    "id": row[0],
                    "shelter_id": row[1],
                    "category": row[2],
                    "quantity": row[3],
                    "status": row[4],
                    "claimed_by": row[5],
                    "version": row[6],
                }
    finally:
        conn.close()

    publish_event(
        {
            "event": "need.claimed",
            "need_id": result["id"],
            "shelter_id": result["shelter_id"],
            "claimed_by": result["claimed_by"],
        }
    )
    return result