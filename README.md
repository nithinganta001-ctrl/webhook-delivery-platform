# Event-Driven Webhook Delivery Platform 

FastAPI accepts events, Kafka queues them, and a worker delivers them as signed webhooks.
PostgreSQL stores delivery records; Redis stops two workers sending the same delivery at once.

End-to-end delivery is checked with Github Actions.

## Run (needs Docker)
    docker compose up --build
Open http://localhost:8000/docs and send the header `x-api-key: local-dev-key`.

1. POST /subscriptions with `url` and `secret`
2. POST /events with an `Idempotency-Key` header
3. GET /deliveries/{delivery_id}

## Tests
    docker compose up -d
    docker compose stop worker
    docker compose run --rm -e API_KEY=test-key api pytest

## Behaviour and limits
- Delivery is at-least-once: receivers should deduplicate on `X-Delivery-Id`.
- Up to 3 attempts with exponential backoff.
- One shared API key, secrets stored unencrypted, no URL safety (SSRF) checks: local use only.
- A slow endpoint delays the rest of its batch.
