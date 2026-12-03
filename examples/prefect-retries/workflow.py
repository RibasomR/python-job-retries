# /// script
# requires-python = ">=3.12"
# dependencies = ["prefect==3.9.6"]
# ///

from contextlib import closing
from pathlib import Path
from sqlite3 import connect
from tempfile import TemporaryDirectory

from prefect import flow, get_run_logger, task
from prefect.cache_policies import NO_CACHE


def retry_timeout(_task, _task_run, state) -> bool:
    try:
        state.result()
    except TimeoutError:
        return True
    except Exception:
        return False
    return False


@task(retries=1, retry_delay_seconds=1, retry_condition_fn=retry_timeout, cache_policy=NO_CACHE)
def submit_charge(database: Path, operation_key: str, amount_cents: int) -> str:
    logger = get_run_logger()
    # This database plays the role of the provider, including its durable deduplication.
    with closing(connect(database)) as provider, provider:
        inserted = provider.execute(
            "INSERT INTO receipts VALUES (?, ?) ON CONFLICT (operation_key) DO NOTHING",
            (operation_key, amount_cents),
        ).rowcount
        stored_amount = provider.execute(
            "SELECT amount_cents FROM receipts WHERE operation_key = ?", (operation_key,)
        ).fetchone()[0]
        if stored_amount != amount_cents:
            raise ValueError("An operation key cannot be reused with a different amount")

    if inserted:
        logger.info("Provider committed %s; simulating a lost response", operation_key)
        raise TimeoutError("Response lost after the provider committed")

    logger.info("Provider returned the existing receipt for %s", operation_key)
    return operation_key


@flow(name="recover-a-lost-payment-response")
def deliver(database: Path, operation_key: str, amount_cents: int) -> str:
    return submit_charge(database, operation_key, amount_cents)


def demo(database: Path) -> None:
    with closing(connect(database)) as provider, provider:
        provider.execute(
            "CREATE TABLE receipts (operation_key TEXT PRIMARY KEY, amount_cents INTEGER NOT NULL)"
        )

    first = deliver(database, "invoice-42", 1250)
    replay = deliver(database, "invoice-42", 1250)
    with closing(connect(database)) as provider:
        receipts = provider.execute("SELECT operation_key, amount_cents FROM receipts").fetchall()

    if first != replay or receipts != [("invoice-42", 1250)]:
        raise AssertionError(
            f"Expected a replay and one receipt, got {first}, {replay}, {receipts}"
        )
    print(f"First receipt: {first}\nReplay receipt: {replay}\nProvider receipts: {receipts}")


if __name__ == "__main__":
    with TemporaryDirectory(prefix="prefect-retries-") as directory:
        demo(Path(directory) / "provider.db")
