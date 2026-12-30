"""Needs PostgreSQL and Redis running. Kafka and outgoing HTTP are faked."""
import uuid
import httpx, pytest
from fastapi.testclient import TestClient
import app as service, worker

@pytest.fixture
def setup(monkeypatch):
    queued, codes = [], []
    monkeypatch.setenv("API_KEY", "test-key")
    monkeypatch.setattr(service, "publish", queued.append)
    monkeypatch.setattr(worker.time, "sleep", lambda s: None)
    monkeypatch.setattr(worker.httpx, "post", lambda url, **kw: httpx.Response(codes.pop(0)))
    with TestClient(service.app, headers={"x-api-key": "test-key"}) as client:
        sid = client.post("/subscriptions", json={"url": "https://example.com", "secret": "s"}).json()["id"]
        key = str(uuid.uuid4())
        def send():
            return client.post("/events", json={"subscription_id": sid, "data": {"a": 1}},
                               headers={"Idempotency-Key": key}).json()
        yield client, send, queued, codes

def run(client, send, codes, responses):
    codes.extend(responses)
    i = send()["delivery_id"]
    worker.deliver(i)
    return client.get(f"/deliveries/{i}").json()

def test_retry_then_success(setup):
    client, send, _, codes = setup
    result = run(client, send, codes, [500, 200])
    assert (result["status"], result["attempts"]) == ("delivered", 2)

def test_fails_after_three_attempts(setup):
    client, send, _, codes = setup
    assert run(client, send, codes, [500, 500, 500])["status"] == "failed"

def test_duplicate_is_not_sent_again(setup):
    client, send, queued, codes = setup
    run(client, send, codes, [200])
    assert send()["duplicate"] is True
    assert len(queued) == 1

def test_wrong_api_key(setup):
    client = setup[0]
    assert client.get("/deliveries/1", headers={"x-api-key": "no"}).status_code == 401

def test_leftover_lock_does_not_drop_delivery(setup, monkeypatch):
    client, send, _, codes = setup
    codes.append(200)
    i = send()["delivery_id"]
    worker.cache.set(f"lock:{i}", 1)
    monkeypatch.setattr(worker.time, "sleep", lambda s: worker.cache.delete(f"lock:{i}"))
    worker.deliver(i)
    assert client.get(f"/deliveries/{i}").json()["status"] == "delivered"
