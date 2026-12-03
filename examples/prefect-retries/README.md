# Recovering a lost response with Prefect

An orchestration retry may run after the upstream operation has already committed.
This example forces that failure and shows how to recover the original receipt.

1. A Prefect task submits a fictional 1,250-cent charge. The simulated provider
   commits the receipt in SQLite, then the response is deliberately lost.
2. Prefect retries the task once on `TimeoutError`. The operation key is unchanged.
   A unique constraint lets the provider return the existing receipt.
3. A second flow run delivers the same request again. The script checks that both
   flows got the same receipt and that the provider still holds exactly one row.

## Run locally

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/). Run from the repository root:

```bash
(
  prefect_demo_home=$(mktemp -d)
  trap 'rm -r -- "$prefect_demo_home"' EXIT
  PREFECT_HOME="$prefect_demo_home" PREFECT_SERVER_ANALYTICS_ENABLED=false \
    env -u PREFECT_API_URL uv run --python 3.12 examples/prefect-retries/workflow.py
)
```

The script uses Prefect's local temporary server and a disposable SQLite database.
It needs no cloud account or payment API. The final output is:

```text
First receipt: invoice-42
Replay receipt: invoice-42
Provider receipts: [('invoice-42', 1250)]
```

Prefect controls which failure triggers a retry and how long it waits. The
provider's durable operation key controls whether that retry has a second side
effect. Task caching is disabled so that the replay exercises the provider.
With a real provider, the caller needs a stable idempotency key or a reliable
lookup of the original request before resending an ambiguous operation.
