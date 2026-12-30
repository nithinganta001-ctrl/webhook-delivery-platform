import os
import psycopg

URL = os.getenv("DATABASE_URL", "postgresql://app:app@localhost:5432/app")

SCHEMA = """
CREATE TABLE IF NOT EXISTS subscriptions(
  id SERIAL PRIMARY KEY, url TEXT NOT NULL, secret TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS deliveries(
  id SERIAL PRIMARY KEY,
  subscription_id INT NOT NULL REFERENCES subscriptions(id),
  idempotency_key TEXT NOT NULL,
  payload TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INT NOT NULL DEFAULT 0,
  last_error TEXT,
  UNIQUE(subscription_id, idempotency_key));
"""

def connect():
    return psycopg.connect(URL)

def init():
    with connect() as c:
        c.execute("SELECT pg_advisory_xact_lock(1)")  # API and worker may start together
        c.execute(SCHEMA)
