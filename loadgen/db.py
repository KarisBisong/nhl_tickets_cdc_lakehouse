"""Database connection for the load generator.

Think of the database as the shop's notebook. This file is the key that opens it.
"""

import os  # lets Python read "environment variables" (settings like PG_USER)

import psycopg  # the library that talks to Postgres
from dotenv import load_dotenv  # reads the .env file


def connect() -> psycopg.Connection:
    """Open a connection to the OLTP Postgres (the CDC source)."""

    # Read the .env file (PG_USER=..., PG_PASSWORD=...) and make those values available below.
    # Settings already in your terminal win, so CI can override them.
    load_dotenv()

    return psycopg.connect(
        # Where the database lives. .get(name, default) means "use this setting, or the default if it's missing".
        host=os.environ.get("PG_HOST", "localhost"),   # localhost = this computer
        port=int(os.environ.get("PG_PORT", "5434")),   # the "door number" Docker gives Postgres (see compose.yaml)
        dbname="tickets",

        # Username and password. os.environ[name] (no default) crashes straight away if they're
        # missing, which is what we want: better a clear error than guessing a password.
        user=os.environ["PG_USER"],
        password=os.environ["PG_PASSWORD"],

        # All our tables live in a schema (a folder) called "tickets". This says "look in that folder",
        # so the SQL can say `customers` instead of `tickets.customers`.
        options="-c search_path=tickets",

        # Each action opens its own transaction with conn.transaction(). With autocommit off,
        # any stray query would leave a transaction open and those blocks would become savepoints
        # inside it: nothing would commit until the very end.
        # In plain words: every action gets saved the moment it finishes, so Debezium sees it right away.
        autocommit=True,
    )
