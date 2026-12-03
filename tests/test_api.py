from fastapi.testclient import TestClient

from job_retries.api import create_app


def test_api_reservation_run_and_replay(store):
    with TestClient(create_app(store.dsn)) as client:
        account_response = client.post("/accounts", json={"credits": 3})
        assert account_response.status_code == 201
        account = account_response.json()["id"]
        path = f"/accounts/{account}/jobs"
        request = {"input": "a document", "cost": 1}
        headers = {"Idempotency-Key": "request-1"}
        job_response = client.post(path, json=request, headers=headers)
        assert job_response.status_code == 201
        job = job_response.json()["id"]
        replay = client.post(path, json=request, headers=headers)
        assert replay.json()["id"] == job
        for _ in range(2):
            result = client.post(f"/jobs/{job}/run")
            assert result.status_code == 200
            assert result.json() == {"status": "completed", "result": "A DOCUMENT"}
        assert client.get(f"/accounts/{account}/balance").json() == {
            "available": 2,
            "reserved": 0,
            "consumed": 1,
        }
        assert client.get(f"/jobs/{job}").json()["state"] == "completed"
        conflict = client.post(path, json={"input": "different", "cost": 1}, headers=headers)
        assert conflict.status_code == 409


def test_api_rejects_invalid_input_and_reports_missing_records(store):
    with TestClient(create_app(store.dsn)) as client:
        assert client.post("/accounts", json={"credits": -1}).status_code == 422
        account = client.post("/accounts", json={"credits": 0}).json()["id"]
        path = f"/accounts/{account}/jobs"
        assert client.post(path, json={"input": "x", "cost": 1}).status_code == 422
        insufficient = client.post(
            path, json={"input": "x", "cost": 1}, headers={"Idempotency-Key": "request-1"}
        )
        assert insufficient.status_code == 409
        missing = client.get("/jobs/00000000-0000-0000-0000-000000000000")
        assert missing.status_code == 404
