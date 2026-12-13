import json
import os
import threading
import time
from contextlib import asynccontextmanager
from typing import Optional

import pika
import psycopg2
from fastapi import FastAPI, Query
from pydantic import BaseModel, Field

DATABASE_URL = os.getenv("DATABASE_URL")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "rabbitmq")
QUEUE_NAME = "needs_events"
stop_event = threading.Event()


def get_conn():
    return psycopg2.connect(DATABASE_URL)


def init_db():
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS subscriptions (
                        id SERIAL PRIMARY KEY,
                        org_id TEXT NOT NULL,
                        category TEXT NOT NULL,
                        UNIQUE(org_id, category)
                    );
                """)
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS notifications (
                        id SERIAL PRIMARY KEY,
                        org_id TEXT NOT NULL,
                        need_id INT NOT NULL,
                        message TEXT NOT NULL,
                        created_at TIMESTAMP DEFAULT NOW()
                    );
                """)
    finally:
        conn.close()


def handle_event(event: dict):
    if event.get("event") != "need.created":
        return
    category = event["category"]
    need_id = event["need_id"]
    shelter_id = event["shelter_id"]
    quantity = event["quantity"]

    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT org_id FROM subscriptions WHERE category = %s",
                    (category,),
                )
                orgs = cur.fetchall()
                msg = f"Urgent: {shelter_id} needs {quantity} units of {category} (Need #{need_id})"
                for (org_id,) in orgs:
                    cur.execute(
                        "INSERT INTO notifications (org_id, need_id, message) VALUES (%s, %s, %s)",
                        (org_id, need_id, msg),
                    )
    finally:
        conn.close()


def consume_loop():
    while not stop_event.is_set():
        try:
            params = pika.ConnectionParameters(host=RABBITMQ_HOST)
            connection = pika.BlockingConnection(params)
            channel = connection.channel()
            channel.queue_declare(queue=QUEUE_NAME, durable=True)
            channel.basic_qos(prefetch_count=1)

            def callback(ch, method, properties, body):
                event = json.loads(body.decode("utf-8"))
                handle_event(event)
                ch.basic_ack(delivery_tag=method.delivery_tag)

            channel.basic_consume(queue=QUEUE_NAME, on_message_callback=callback)
            print("[notification-service] Connected to RabbitMQ, waiting for events...")
            channel.start_consuming()
        except Exception as e:
            print(f"[notification-service] RabbitMQ error: {e}. Retrying in 3s...")
            time.sleep(3)


@asynccontextmanager
async def lifespan(app: FastAPI):
    init_db()
    worker_thread = threading.Thread(target=consume_loop, daemon=True)
    worker_thread.start()
    yield
    stop_event.set()


app = FastAPI(title="Notification & Subscription Service", lifespan=lifespan)


class SubscriptionCreate(BaseModel):
    org_id: str = Field(..., examples=["Org-Alpha"])
    category: str = Field(..., examples=["water"])


@app.get("/health")
def health():
    return {"status": "ok", "service": "notification-service"}


@app.post("/subscriptions", status_code=201)
def create_subscription(payload: SubscriptionCreate):
    conn = get_conn()
    try:
        with conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO subscriptions (org_id, category)
                    VALUES (%s, %s)
                    ON CONFLICT (org_id, category) DO NOTHING
                    """,
                    (payload.org_id, payload.category.lower()),
                )
    finally:
        conn.close()
    return {"org_id": payload.org_id, "category": payload.category.lower(), "subscribed": True}


@app.get("/notifications")
def list_notifications(org_id: Optional[str] = Query(default=None)):
    conn = get_conn()
    try:
        with conn.cursor() as cur:
            if org_id:
                cur.execute(
                    "SELECT id, org_id, need_id, message, created_at FROM notifications WHERE org_id = %s ORDER BY id DESC",
                    (org_id,),
                )
            else:
                cur.execute(
                    "SELECT id, org_id, need_id, message, created_at FROM notifications ORDER BY id DESC"
                )
            rows = cur.fetchall()
            return [
                {
                    "id": r[0],
                    "org_id": r[1],
                    "need_id": r[2],
                    "message": r[3],
                    "created_at": str(r[4]),
                }
                for r in rows
            ]
    finally:
        conn.close()