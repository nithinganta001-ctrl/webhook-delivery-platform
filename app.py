import hmac, json, os
from contextlib import asynccontextmanager
from functools import lru_cache
from fastapi import Depends, FastAPI, Header, HTTPException
from kafka import KafkaProducer
from pydantic import BaseModel, HttpUrl
import db

TOPIC = "deliveries"

@lru_cache
def producer():
    return KafkaProducer(bootstrap_servers=os.getenv("KAFKA_URL", "localhost:9092"), acks="all")

def publish(delivery_id: int):
    producer().send(TOPIC, str(delivery_id).encode()).get(timeout=10)

def require_key(x_api_key: str = Header()):
    expected = os.getenv("API_KEY", "")
    if not expected or not hmac.compare_digest(x_api_key.encode(), expected.encode()):
        raise HTTPException(401, "Invalid API key")

@asynccontextmanager
async def lifespan(_):
    db.init()
    yield

app = FastAPI(title="Webhook Delivery Platform", lifespan=lifespan,
              dependencies=[Depends(require_key)])

class Subscription(BaseModel):
    url: HttpUrl
    secret: str

class Event(BaseModel):
    subscription_id: int
    data: dict

@app.post("/subscriptions", status_code=201)
def subscribe(s: Subscription):
    with db.connect() as c:
        row = c.execute("INSERT INTO subscriptions(url, secret) VALUES(%s,%s) RETURNING id",
                        (str(s.url), s.secret)).fetchone()
    return {"id": row[0]}

@app.post("/events", status_code=202)
def create_event(e: Event, idempotency_key: str = Header()):
    with db.connect() as c:
        if not c.execute("SELECT 1 FROM subscriptions WHERE id=%s", (e.subscription_id,)).fetchone():
            raise HTTPException(404, "Unknown subscription")
        new = c.execute(
            "INSERT INTO deliveries(subscription_id, idempotency_key, payload) VALUES(%s,%s,%s) "
            "ON CONFLICT DO NOTHING RETURNING id",
            (e.subscription_id, idempotency_key, json.dumps(e.data))).fetchone()
        delivery_id, status = c.execute(
            "SELECT id, status FROM deliveries WHERE subscription_id=%s AND idempotency_key=%s",
            (e.subscription_id, idempotency_key)).fetchone()
    # A repeat of a still-pending event is re-queued, in case the first publish failed.
    if status == "pending":
        try:
            publish(delivery_id)
        except Exception:
            raise HTTPException(503, "Queue unavailable; retry with the same Idempotency-Key")
    return {"delivery_id": delivery_id, "duplicate": new is None}

@app.get("/deliveries/{delivery_id}")
def get_delivery(delivery_id: int):
    with db.connect() as c:
        row = c.execute("SELECT status, attempts, last_error FROM deliveries WHERE id=%s",
                        (delivery_id,)).fetchone()
    if not row:
        raise HTTPException(404, "Unknown delivery")
    return {"status": row[0], "attempts": row[1], "last_error": row[2]}
