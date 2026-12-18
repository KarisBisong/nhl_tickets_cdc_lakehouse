"""Integration test: does every change in Postgres really reach its topic?

It starts the real stack, registers the connector, runs loadgen, then checks three things:
  1. every table produced the kinds of events it should (created / updated / deleted)
  2. updates and deletes carry the "before" row, and every delete is followed by a tombstone
  3. replaying each topic from the start rebuilds exactly what's in Postgres, column by column

Run it with:  pytest -m integration
It leaves the stack running and only adds data, so it's safe on your local setup.
Don't run loadgen at the same time: Postgres would change while the test is comparing.
"""

import json
import random
import subprocess
import time
import urllib.request
from datetime import datetime
from pathlib import Path

import pytest

from loadgen import actions
from loadgen.connection import connect
from loadgen.debezium_lag import slot_lag, wait_caught_up
from loadgen.loop import run
from loadgen.starting_data import add_starting_data

pytestmark = pytest.mark.integration  # every test in this file needs Docker

ROOT = Path(__file__).parent.parent
RUN_SECONDS = 30
RATE = 50

# table -> (primary key columns, events the workload must produce)
# Games and listings are never deleted, order_items are never updated, and teams never change at all.
TABLES = {
    "teams": (["team_abbrev"], set()),
    "customers": (["customer_id"], {"c", "u", "d"}),
    "games": (["game_id"], {"c", "u"}),
    "listings": (["listing_id"], {"c", "u"}),
    "orders": (["order_id"], {"c", "u", "d"}),
    "order_items": (["order_id", "listing_id"], {"c", "d"}),
}


def wait_for(what, check, timeout=120):
    """Call check() every second until it returns something true."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(1)
    pytest.fail(f"timed out after {timeout}s waiting for {what}")


def connect_api_is_up():
    try:
        with urllib.request.urlopen("http://localhost:8083/connectors", timeout=5) as response:
            return response.status == 200
    except OSError:  # not listening yet
        return False


def read_topic(table):
    """Every message on the topic as (key, event). A tombstone's event is None.

    Messages are Avro. --use-schema-registry makes rpk fetch each message's schema from the registry
    and print the message as plain JSON.
    """
    out = subprocess.run(
        ["docker", "exec", "tix_redpanda", "rpk", "topic", "consume", f"tix.tickets.{table}",
         "--use-schema-registry=key,value",
         "-o", ":end", "-f", "%k\t%v\n"],  # from the start up to the current end, one message per line
        capture_output=True, text=True, check=True, timeout=120,
    ).stdout
    key_columns = TABLES[table][0]
    messages = []
    for line in out.split("\n"):
        if line:
            key, value = line.split("\t", 1)
            key = json.loads(key)
            messages.append((tuple(key[c] for c in key_columns), json.loads(value) if value else None))
    return messages


def normalise(row):
    """Debezium sends timestamps as text; turn them back into datetimes so they compare with Postgres's."""
    return {c: datetime.fromisoformat(v) if c.endswith("_at") and isinstance(v, str) else v for c, v in row.items()}


@pytest.fixture(scope="module")
def cdc():
    """Run the workload once; every test below looks at the result."""
    subprocess.run(["docker", "compose", "up", "-d", "--wait"], cwd=ROOT, check=True)
    wait_for("Kafka Connect", connect_api_is_up)
    subprocess.run(["./scripts/register_connector.sh"], cwd=ROOT, check=True)

    rng = random.Random(42)
    with connect() as conn, pytest.MonkeyPatch.context() as patch:
        wait_for("Debezium to connect to the slot", lambda: (lag := slot_lag(conn)) and lag.active)
        # Remember where the WAL is now, so we can tell this run's events from older ones
        start_lsn = conn.execute("select pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint").fetchone()[0]

        # Unpaid orders normally expire after 30 s, as long as the whole run: use 5 s here
        patch.setattr(actions, "PENDING_TIMEOUT_SECONDS", 5)
        add_starting_data(conn, rng)
        stats = run(conn, rng, RATE, RUN_SECONDS)
        # Rare actions might not come up in 30 s, so do each one once more. No luck involved.
        # For timeout_pending that takes a spare unpaid order and a timeout of 0 (expired straight away).
        patch.setattr(actions, "PENDING_TIMEOUT_SECONDS", 0)
        assert actions.place_order(conn, rng)
        for name, (action, _) in actions.ACTIONS.items():
            assert action(conn, rng), f"{name} found nothing to do"

        assert wait_caught_up(conn, timeout=60) is not None, "Debezium did not confirm every change"

        postgres = {}
        for table, (key_columns, _) in TABLES.items():
            cursor = conn.execute(f"select * from {table}")
            columns = [c.name for c in cursor.description]
            rows = [dict(zip(columns, values, strict=True)) for values in cursor]
            postgres[table] = {tuple(row[c] for c in key_columns): row for row in rows}

    topics = {table: read_topic(table) for table in TABLES}
    return {"start_lsn": start_lsn, "stats": stats, "postgres": postgres, "topics": topics}


def test_registry_enforces_the_contract_rule(cdc):
    """Every topic's schemas must be checked with FULL_TRANSITIVE (set by scripts/register_connector.sh)."""
    for table in TABLES:
        for part in ("key", "value"):
            url = f"http://localhost:18081/config/tix.tickets.{table}-{part}?defaultToGlobal=true"
            with urllib.request.urlopen(url, timeout=5) as response:
                assert json.load(response)["compatibilityLevel"] == "FULL_TRANSITIVE"


def test_workload_ran_without_errors(cdc):
    assert sum(cdc["stats"].done.values()) > 0
    assert not cdc["stats"].errors


@pytest.mark.parametrize("table", TABLES)
def test_expected_events_arrived(cdc, table):
    ops = {e["op"] for _, e in cdc["topics"][table] if e and e["op"] != "r" and e["source"]["lsn"] >= cdc["start_lsn"]}
    assert ops == TABLES[table][1]


@pytest.mark.parametrize("table", TABLES)
def test_before_values_and_tombstones(cdc, table):
    messages = cdc["topics"][table]
    for i, (key, event) in enumerate(messages):
        if event and event["op"] in ("u", "d"):
            assert event["before"], f"{event['op']} event for {key} has no before row"
        if event and event["op"] == "d":
            assert messages[i + 1:i + 2] == [(key, None)], f"no tombstone after the delete of {key}"


@pytest.mark.parametrize("table", TABLES)
def test_replaying_the_topic_rebuilds_the_table(cdc, table):
    rebuilt = {}
    for key, event in cdc["topics"][table]:
        if event is None:
            continue
        if event["op"] == "d":
            rebuilt.pop(key, None)
        else:
            rebuilt[key] = normalise(event["after"])
    postgres = cdc["postgres"][table]
    different = [key for key in rebuilt.keys() | postgres.keys() if rebuilt.get(key) != postgres.get(key)]
    assert not different, f"{len(different)} rows differ, e.g. {different[:3]}"
