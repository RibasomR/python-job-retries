# Retrying a Python job without charging twice

[![Tests](https://github.com/RibasomR/python-job-retries/actions/workflows/test.yml/badge.svg)](https://github.com/RibasomR/python-job-retries/actions/workflows/test.yml)

A small Python backend example with a FastAPI API, PostgreSQL transactions and
concurrent integration tests. A job reserves one credit, saves a result and can
be delivered again after its caller loses the response.

This is original demonstration code accompanying my
[engineering note](https://github.com/RibasomR/RibasomR/blob/main/articles/retrying-a-python-job-without-charging-twice.md).
Credits are fictional units. The provider in the HTTP demo uppercases a string.

The [Prefect example](examples/prefect-retries/) runs a separate failure scenario:
the provider commits a receipt, the caller loses the response, and Prefect retries
with the same operation key.

![Captured output of the Docker demo showing one reserved credit, a saved result, a replay and one consumed credit](assets/demo-output.png)

## The exercise

Build a billable job endpoint that accepts duplicate submissions and overlapping
workers. Reserve the customer's credits once, return a stored result on replay,
and show what happens when the provider succeeds before the local database commit.
The implementation and tests below make each of those outcomes reproducible.

## The flow

| Event | Available | Reserved | Consumed |
| --- | ---: | ---: | ---: |
| Account starts | 3 | 0 | 0 |
| Create a job costing one credit | 2 | 1 | 0 |
| Submit the same key again | 2 | 1 | 0 |
| Complete the job | 2 | 0 | 1 |
| Replay a completed job | 2 | 0 | 1 |

If the provider rejects the job permanently, the reservation is released and
the available balance returns to three. A temporary exception leaves one credit
reserved for a later attempt.

## Start with Docker

Requires Docker and Docker Compose. Ports 8000 and 55442 must be free.

```bash
git clone https://github.com/RibasomR/python-job-retries.git
cd python-job-retries
docker compose up --build --wait
docker compose run --rm api python -m job_retries demo
```

Expected final output:

```text
After reservation: {"available": 2, "reserved": 1, "consumed": 0}
First execution: {"status": "completed", "result": "A GENERATED DOCUMENT"}
Replay: {"status": "completed", "result": "A GENERATED DOCUMENT"}
Final balance: {"available": 2, "reserved": 0, "consumed": 1}
```

Open [the interactive API](http://127.0.0.1:8000/docs). Create an account with
`{"credits": 3}`, then copy its ID into `POST /accounts/{account_id}/jobs`. Use
`{"input": "a document", "cost": 1}` and the `Idempotency-Key` header `request-1`.
Run the returned job ID with `POST /jobs/{job_id}/run`, then run it again and check
`GET /accounts/{account_id}/balance`.

The API listens on loopback through Compose. This local demo has no authentication.
Account creation mints fictional credits and every caller can access every job.
Use the development API only on your own machine.

Stop and remove the disposable database when finished:

```bash
docker compose down --volumes
```

## Read the code

- [schema.sql](src/job_retries/schema.sql) defines the balance, reservation state
  and idempotency constraints. The job row is also its credit reservation record.
- [store.py](src/job_retries/store.py) contains the transactions and worker logic.
- [test_jobs.py](tests/test_jobs.py) exercises competing connections against a real
  PostgreSQL instance, including failure recovery and the external side-effect gap.
- [test_api.py](tests/test_api.py) runs the complete HTTP reservation/replay flow.

Job creation locks the account row, checks the account-scoped request key and
reserves credits in the same transaction. An existing key must match both the
input and cost. Different parameters receive HTTP 409.

The worker tries a transaction-scoped PostgreSQL advisory lock derived from the
job ID. A competing worker receives `processing` (HTTP 202) without calling the
provider. The first worker holds its transaction and connection while the provider
runs, but does not hold the account's balance row. A completed replay returns
the stored result. A permanent failure and credit release commit together.

The database constraints also reject negative available balances and duplicate
account/request-key pairs. Balance reads use one SQL statement for a consistent
snapshot of available, reserved and consumed credits.

## Failure boundaries

- The provider may finish and the worker may fail before the local commit.
  A retry can invoke the provider a second time. The integration test
  `test_external_side_effect_before_local_commit_can_repeat` deliberately shows
  two provider effects and one consumed customer credit.
- A provider-supported idempotency key or a reconciliation protocol is needed
  to address that external charge. A database transaction alone cannot make
  a remote side effect atomic with the local commit.
- Losing the PostgreSQL connection releases the lock, so another worker can
  start while the earlier external call is still running. All workers must follow
  the same locking protocol. The 64-bit lock hash can also serialize unrelated
  jobs on a collision.
- A long-running call occupies a database connection. Production systems need
  bounded provider timeouts, an explicit recovery policy and connection budgeting.
  This example has explicit execution via HTTP and an injected provider in tests.
  A queue, delivery scheduling, authentication and a deployment are further work.
- Reservations are kept after an uncertain failure. Automatically returning those
  credits could be wrong while the provider's outcome is unknown.

## Run the tests

Requires Python 3.12+ and [uv](https://docs.astral.sh/uv/).
The committed lockfile fixes Python dependency versions. The commands below use
the disposable Compose PostgreSQL database.

```bash
docker compose up -d --wait postgres
uv sync --frozen --python 3.12
export TEST_DATABASE_URL=postgresql://demo:demo@127.0.0.1:55442/retries
uv run --frozen pytest -q -W error
uv run --frozen ruff check .
uv run --frozen ruff format --check .
docker compose down --volumes
```

Each test creates and removes its own randomly named PostgreSQL schema. The test
database user therefore needs schema creation privileges. A missing database URL
fails the tests. Tests use events and barriers to coordinate competing workers.
CI runs the same suite on Python 3.12 and 3.13 with PostgreSQL 17.

The demonstration can also run without the API container:

```bash
export DATABASE_URL=postgresql://demo:demo@127.0.0.1:55442/retries
uv run --frozen python -m job_retries demo
uv run --frozen python -m job_retries serve
```

`serve` initializes the schema and binds to `127.0.0.1:8000` by default.

## References

- [PostgreSQL advisory locks](https://www.postgresql.org/docs/17/explicit-locking.html#ADVISORY-LOCKS)
- [Psycopg transaction contexts](https://www.psycopg.org/psycopg3/docs/basic/transactions.html)

MIT licensed. The repository history records this example's actual development.
