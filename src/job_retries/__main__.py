import argparse
import json
import os

import uvicorn

from job_retries.api import create_app
from job_retries.store import Store


def main() -> None:
    parser = argparse.ArgumentParser(description="PostgreSQL job reservation demo")
    parser.add_argument("command", choices=["init-db", "demo", "serve"])
    args = parser.parse_args()
    dsn = os.environ.get("DATABASE_URL")
    if not dsn:
        parser.error("Set DATABASE_URL to a PostgreSQL connection string")
    store = Store(dsn)
    store.initialize()
    if args.command == "demo":
        account = store.create_account(3)
        job = store.create_job(account, "demo-job", "a generated document", 1)
        print("After reservation:", json.dumps(store.get_balance(account)))
        for label in ["First execution", "Replay"]:
            print(label + ":", json.dumps(store.run_job(job["id"], str.upper)))
        print("Final balance:", json.dumps(store.get_balance(account)))
    elif args.command == "serve":
        uvicorn.run(create_app(dsn), host=os.environ.get("HOST", "127.0.0.1"), port=8000)


if __name__ == "__main__":
    main()
