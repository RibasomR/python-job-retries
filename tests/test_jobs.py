from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from uuid import uuid4

import pytest

from job_retries.store import (
    IdempotencyConflict,
    InsufficientCredits,
    NotFound,
    PermanentProviderError,
)


def test_initial_credits_create_an_account(store):
    account = store.create_account(3)
    assert store.get_balance(account) == {"available": 3, "reserved": 0, "consumed": 0}


def test_request_replay_reuses_the_original_reservation(store):
    account = store.create_account(3)
    job = store.create_job(account, "request-1", "a document", 1)
    replay = store.create_job(account, "request-1", "a document", 1)
    assert replay["id"] == job["id"]
    assert store.get_balance(account) == {"available": 2, "reserved": 1, "consumed": 0}


@pytest.mark.parametrize("body,cost", [("different input", 1), ("same input", 2)])
def test_reusing_a_key_with_different_parameters_is_rejected(store, body, cost):
    account = store.create_account(3)
    store.create_job(account, "request-1", "same input", 1)
    with pytest.raises(IdempotencyConflict):
        store.create_job(account, "request-1", body, cost)
    assert store.get_balance(account)["reserved"] == 1


def test_concurrent_submission_with_one_key_reserves_once(store):
    account = store.create_account(3)
    ready = Barrier(6)

    def submit():
        ready.wait(timeout=5)
        return store.create_job(account, "same-key", "a document", 1)["id"]

    with ThreadPoolExecutor(max_workers=6) as pool:
        futures = [pool.submit(submit) for _ in range(6)]
        ids = [future.result(timeout=10) for future in futures]
    assert len(set(ids)) == 1
    assert store.get_balance(account) == {"available": 2, "reserved": 1, "consumed": 0}


def test_concurrent_different_jobs_cannot_overdraw_an_account(store):
    account = store.create_account(1)
    ready = Barrier(4)

    def submit(index):
        ready.wait(timeout=5)
        try:
            store.create_job(account, f"request-{index}", "a document", 1)
            return True
        except InsufficientCredits:
            return False

    with ThreadPoolExecutor(max_workers=4) as pool:
        outcomes = list(pool.map(submit, range(4)))
    assert sum(outcomes) == 1
    assert store.get_balance(account) == {"available": 0, "reserved": 1, "consumed": 0}


def test_a_second_worker_does_not_call_the_provider_while_the_first_is_running(store):
    account = store.create_account(3)
    job = store.create_job(account, "request-1", "a document", 1)
    provider_started = Event()
    release_provider = Event()
    calls = []

    def slow_provider(body):
        calls.append(body)
        provider_started.set()
        assert release_provider.wait(timeout=10)
        return "saved document"

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(store.run_job, job["id"], slow_provider)
        try:
            assert provider_started.wait(timeout=5)
            second = pool.submit(store.run_job, job["id"], slow_provider)
            assert second.result(timeout=5) == {"status": "processing", "result": None}
            # The long-running job does not lock the account's balance row.
            independent = pool.submit(store.create_job, account, "request-2", "another", 1)
            assert independent.result(timeout=5)["state"] == "reserved"
        finally:
            release_provider.set()
        assert first.result(timeout=5) == {"status": "completed", "result": "saved document"}
    assert calls == ["a document"]


def test_replay_after_commit_and_lost_response_returns_the_saved_result(store):
    account = store.create_account(3)
    job = store.create_job(account, "request-1", "a document", 1)
    calls = []

    def provider(body):
        calls.append(body)
        return "saved document"

    def request_that_loses_its_response():
        store.run_job(job["id"], provider)
        raise ConnectionError("response lost after database commit")

    with pytest.raises(ConnectionError):
        request_that_loses_its_response()
    assert store.run_job(job["id"], provider) == {"status": "completed", "result": "saved document"}
    assert calls == ["a document"]
    assert store.get_balance(account) == {"available": 2, "reserved": 0, "consumed": 1}


def test_transient_failure_preserves_the_reservation_and_releases_the_lock(store):
    account = store.create_account(3)
    job = store.create_job(account, "request-1", "a document", 1)

    def unavailable_provider(body):
        raise TimeoutError("temporarily unavailable")

    with pytest.raises(TimeoutError):
        store.run_job(job["id"], unavailable_provider)
    assert store.get_balance(account) == {"available": 2, "reserved": 1, "consumed": 0}
    assert store.run_job(job["id"], str.upper)["result"] == "A DOCUMENT"
    assert store.get_balance(account) == {"available": 2, "reserved": 0, "consumed": 1}


def test_permanent_failure_releases_the_reservation_once(store):
    account = store.create_account(3)
    job = store.create_job(account, "request-1", "a document", 1)
    calls = []

    def rejected_provider(body):
        calls.append(body)
        raise PermanentProviderError("invalid input")

    assert store.run_job(job["id"], rejected_provider)["status"] == "failed"
    assert store.run_job(job["id"], rejected_provider)["status"] == "failed"
    assert calls == ["a document"]
    assert store.get_balance(account) == {"available": 3, "reserved": 0, "consumed": 0}


def test_external_side_effect_before_local_commit_can_repeat(store):
    account = store.create_account(3)
    job = store.create_job(account, "request-1", "a document", 1)
    provider_charges = []

    def provider_that_loses_its_first_response(body):
        provider_charges.append(body)
        if len(provider_charges) == 1:
            raise TimeoutError("provider finished; response was lost before local commit")
        return "saved document"

    with pytest.raises(TimeoutError):
        store.run_job(job["id"], provider_that_loses_its_first_response)
    assert store.run_job(job["id"], provider_that_loses_its_first_response)["status"] == "completed"
    assert len(provider_charges) == 2
    assert store.get_balance(account) == {"available": 2, "reserved": 0, "consumed": 1}


def test_unknown_records_raise_not_found(store):
    with pytest.raises(NotFound):
        store.get_balance(uuid4())
    with pytest.raises(NotFound):
        store.create_job(uuid4(), "request-1", "document", 1)
    with pytest.raises(NotFound):
        store.run_job(uuid4(), str.upper)


@pytest.mark.parametrize("cost", [0, -1])
def test_nonpositive_cost_is_rejected(store, cost):
    account = store.create_account(3)
    with pytest.raises(ValueError):
        store.create_job(account, "request-1", "document", cost)
    assert store.get_balance(account)["available"] == 3
