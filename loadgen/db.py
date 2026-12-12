"""Database connection for the load generator."""

import os

import psycopg
from dotenv import load_dotenv


def connect() -> psycopg.Connection:
    """Open a connection to the OLTP Postgres (the CDC source)."""
    load_dotenv()

    return psycopg.connect(
        host=os.environ.get("PG_HOST", "localhost"),
        port=int(os.environ.get("PG_PORT", "5434")),
        dbname="tickets",
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],
        options="-c search_path=tickets",
        # Each action opens its own transaction with conn.transaction(). With autocommit off,
        # any stray query would leave a transaction open and those blocks would become savepoints
        # inside it: nothing would commit until the very end.
        autocommit=True,
    )