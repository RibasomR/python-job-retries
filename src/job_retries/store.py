from collections.abc import Callable
from importlib.resources import files
from uuid import UUID, uuid4

import psycopg
from psycopg.rows import dict_row


class NotFound(Exception):
    pass


class InsufficientCredits(Exception):
    pass


class IdempotencyConflict(Exception):
    pass


class PermanentProviderError(Exception):
    """The provider rejected the job definitively, so its credits can be released."""


class Store:
    def __init__(self, dsn: str):
        self.dsn = dsn

    def _connect(self):
        return psycopg.connect(self.dsn, row_factory=dict_row, connect_timeout=5)

    def initialize(self) -> None:
        """Create the demo's tables; run once before starting the API."""
        schema = files("job_retries").joinpath("schema.sql").read_text()
        with self._connect() as connection:
            connection.execute(schema)

    def create_account(self, credits: int) -> UUID:
        if credits < 0:
            raise ValueError("Opening credits must be nonnegative")
        account_id = uuid4()
        with self._connect() as connection:
            connection.execute(
                "INSERT INTO accounts (id, available) VALUES (%s, %s)", (account_id, credits)
            )
        return account_id

    def get_balance(self, account_id: UUID) -> dict:
        with self._connect() as connection:
            balance = connection.execute(
                """
                SELECT a.available,
                       COALESCE(SUM(j.cost) FILTER (WHERE j.state = 'reserved'), 0) AS reserved,
                       COALESCE(SUM(j.cost) FILTER (WHERE j.state = 'completed'), 0) AS consumed
                FROM accounts a LEFT JOIN jobs j ON j.account_id = a.id
                WHERE a.id = %s
                GROUP BY a.id
                """,
                (account_id,),
            ).fetchone()
            if balance is None:
                raise NotFound("Account does not exist")
            return balance

    def create_job(self, account_id: UUID, request_key: str, body: str, cost: int) -> dict:
        if cost <= 0:
            raise ValueError("Cost must be positive")
        if not request_key or len(request_key) > 200:
            raise ValueError("Request key must contain 1 to 200 characters")
        with self._connect() as connection:
            # Serialize reservations for this account, not provider execution.
            account = connection.execute(
                "SELECT available FROM accounts WHERE id = %s FOR UPDATE", (account_id,)
            ).fetchone()
            if account is None:
                raise NotFound("Account does not exist")
            existing = connection.execute(
                "SELECT * FROM jobs WHERE account_id = %s AND request_key = %s",
                (account_id, request_key),
            ).fetchone()
            if existing:
                if existing["input"] != body or existing["cost"] != cost:
                    raise IdempotencyConflict("Request key was used with different parameters")
                return existing
            if account["available"] < cost:
                raise InsufficientCredits("Insufficient available credits")
            connection.execute(
                "UPDATE accounts SET available = available - %s WHERE id = %s",
                (cost, account_id),
            )
            return connection.execute(
                """
                INSERT INTO jobs (id, account_id, request_key, input, cost)
                VALUES (%s, %s, %s, %s, %s) RETURNING *
                """,
                (uuid4(), account_id, request_key, body, cost),
            ).fetchone()

    def get_job(self, job_id: UUID) -> dict:
        with self._connect() as connection:
            job = connection.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()
            if job is None:
                raise NotFound("Job does not exist")
            return job

    def run_job(self, job_id: UUID, provider: Callable[[str], str]) -> dict:
        # This connection and transaction stay open while the provider runs.
        # PostgreSQL releases the advisory lock on transaction end or connection loss.
        with self._connect() as connection:
            locked = connection.execute(
                "SELECT pg_try_advisory_xact_lock(hashtextextended(%s::text, 0)) AS acquired",
                (job_id,),
            ).fetchone()["acquired"]
            if not locked:
                return {"status": "processing", "result": None}
            job = connection.execute("SELECT * FROM jobs WHERE id = %s", (job_id,)).fetchone()
            if job is None:
                raise NotFound("Job does not exist")
            if job["state"] != "reserved":
                return {"status": job["state"], "result": job["result"]}
            try:
                result = provider(job["input"])
            except PermanentProviderError:
                connection.execute("UPDATE jobs SET state = 'failed' WHERE id = %s", (job_id,))
                connection.execute(
                    "UPDATE accounts SET available = available + %s WHERE id = %s",
                    (job["cost"], job["account_id"]),
                )
                return {"status": "failed", "result": None}
            # Other exceptions roll back this transaction and keep the reservation.
            connection.execute(
                "UPDATE jobs SET state = 'completed', result = %s WHERE id = %s",
                (result, job_id),
            )
            return {"status": "completed", "result": result}
