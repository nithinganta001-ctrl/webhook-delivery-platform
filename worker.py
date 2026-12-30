import hashlib, hmac, json, logging, os, time
from concurrent.futures import ThreadPoolExecutor
import httpx, redis
from kafka import KafkaConsumer
import db

log = logging.getLogger("worker")
cache = redis.Redis.from_url(os.getenv("REDIS_URL", "redis://localhost:6379/0"))

def sign(secret: str, body: bytes) -> str:
    return hmac.new(secret.encode(), body, hashlib.sha256).hexdigest()

def deliver(delivery_id: int):
    lock = f"lock:{delivery_id}"
    # Wait rather than skip: a crashed worker's lock expires, and skipping would
    # commit the Kafka offset and leave the delivery pending.
    while not cache.set(lock, 1, nx=True, ex=60):
        time.sleep(1)
    try:
        with db.connect() as c:
            row = c.execute(
                "SELECT s.url, s.secret, d.payload, d.status, d.attempts FROM deliveries d "
                "JOIN subscriptions s ON s.id=d.subscription_id WHERE d.id=%s",
                (delivery_id,)).fetchone()
        if not row or row[3] in ("delivered", "failed"):
            return
        url, secret, payload, _, done = row
        body = payload.encode()
        headers = {"Content-Type": "application/json", "X-Signature": sign(secret, body),
                   "X-Delivery-Id": str(delivery_id)}
        for attempt in range(done + 1, 4):
            error = None
            try:
                r = httpx.post(url, content=body, headers=headers, timeout=5)
                if not r.is_success:
                    error = f"HTTP {r.status_code}"
            except httpx.HTTPError as ex:
                error = type(ex).__name__
            status = "delivered" if not error else "failed" if attempt == 3 else "pending"
            with db.connect() as c:
                c.execute("UPDATE deliveries SET status=%s, attempts=%s, last_error=%s WHERE id=%s",
                          (status, attempt, error, delivery_id))
            log.info(json.dumps({"delivery_id": delivery_id, "attempt": attempt,
                                 "status": status, "error": error}))
            if status != "pending":
                return
            time.sleep(2 ** (attempt - 1))
    finally:
        cache.delete(lock)

def main():
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    db.init()
    consumer = KafkaConsumer("deliveries", bootstrap_servers=os.getenv("KAFKA_URL", "localhost:9092"),
                             group_id="workers", enable_auto_commit=False,
                             auto_offset_reset="earliest", max_poll_records=20)
    with ThreadPoolExecutor(max_workers=10) as pool:
        while True:
            batch = consumer.poll(timeout_ms=1000)
            ids = [int(m.value) for records in batch.values() for m in records]
            if ids:
                list(pool.map(deliver, ids))  # commit only after the whole batch is handled
                consumer.commit()

if __name__ == "__main__":
    main()
