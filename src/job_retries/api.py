from typing import Annotated
from uuid import UUID

from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from job_retries.store import IdempotencyConflict, InsufficientCredits, NotFound, Store


class AccountInput(BaseModel):
    credits: int = Field(ge=0, le=1_000_000, strict=True)


class JobInput(BaseModel):
    input: str = Field(min_length=1, max_length=4000)
    cost: int = Field(gt=0, le=1_000_000, strict=True)


def create_app(dsn: str) -> FastAPI:
    app = FastAPI(title="Replay-safe Python jobs", version="0.1.0")
    store = Store(dsn)

    @app.exception_handler(NotFound)
    def missing_record(request: Request, error: NotFound):
        return JSONResponse(status_code=404, content={"detail": str(error)})

    def conflict(request: Request, error: Exception):
        return JSONResponse(status_code=409, content={"detail": str(error)})

    app.add_exception_handler(IdempotencyConflict, conflict)
    app.add_exception_handler(InsufficientCredits, conflict)

    @app.post("/accounts", status_code=201)
    def create_account(data: AccountInput):
        return {"id": store.create_account(data.credits)}

    @app.get("/accounts/{account_id}/balance")
    def balance(account_id: UUID):
        return store.get_balance(account_id)

    @app.post("/accounts/{account_id}/jobs", status_code=201)
    def create_job(
        account_id: UUID,
        data: JobInput,
        idempotency_key: Annotated[str, Header(min_length=1, max_length=200)],
    ):
        return store.create_job(account_id, idempotency_key, data.input, data.cost)

    @app.get("/jobs/{job_id}")
    def job(job_id: UUID):
        return store.get_job(job_id)

    @app.post("/jobs/{job_id}/run")
    def run(job_id: UUID):
        # An intentionally local provider, with no external API or credentials.
        result = store.run_job(job_id, str.upper)
        if result["status"] == "processing":
            return JSONResponse(status_code=202, content=result)
        return result

    return app
