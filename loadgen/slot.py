"""Replication slot lag: how far behind Debezium is, measured from Postgres's side.

Background, in plain words:
- Postgres writes every change into its write-ahead log (WAL), a never-ending tape. Each position
  on the tape has an address called an LSN (log sequence number), like a page number.
- A replication slot is Debezium's bookmark in that tape. Postgres keeps every bit of tape after the
  bookmark, because Debezium hasn't said it's safe to throw away yet.
- So "how far is the tape's end from the bookmark?" = how far behind Debezium is.

Two numbers, two meanings:
- lag      = current position - confirmed_flush_lsn: changes Debezium hasn't confirmed yet.
             This is the "is CDC keeping up?" number.
- retained = current position - restart_lsn: WAL Postgres must keep on disk for this slot.
             This is the "will a stuck slot fill the disk?" number (the M6 alert).
Debezium confirms whenever Kafka Connect saves its offsets (every 5 s, OFFSET_FLUSH_INTERVAL_MS
in compose.yaml), so lag goes up and down within that window even when everything is healthy.
"""

import time
from dataclasses import dataclass

import psycopg

SLOT_NAME = "tickets_cdc"  # must match "slot.name" in connect/tickets-postgres-source.json


@dataclass
class SlotLag:
    active: bool         # is a consumer (Debezium) connected to the slot right now?
    lag_bytes: int       # WAL not yet confirmed by Debezium
    retained_bytes: int  # WAL Postgres is keeping on disk for this slot
    wal_status: str      # "reserved" = fine; "extended"/"unreserved"/"lost" = the slot is in trouble


def slot_lag(conn: psycopg.Connection, slot_name: str = SLOT_NAME) -> SlotLag | None:
    """Read the slot's lag from Postgres. Returns None if the slot doesn't exist (connector never registered)."""
    row = conn.execute(
        """select active,
                  pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint,
                  pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint,
                  wal_status
           from pg_replication_slots
           where slot_name = %s""",
        (slot_name,),
    ).fetchone()
    return SlotLag(*row) if row else None


def wait_caught_up(conn: psycopg.Connection, timeout: float = 30, slot_name: str = SLOT_NAME) -> float | None:
    """Wait until Debezium has confirmed every change written so far. Returns the seconds it took, or None on timeout.

    How: note the tape's current end (an LSN), then check every half second whether the
    bookmark (confirmed_flush_lsn) has reached it. pg_lsn values can be compared with >=.
    """
    target = conn.execute("select pg_current_wal_lsn()").fetchone()[0]
    start = time.monotonic()
    while time.monotonic() - start < timeout:
        row = conn.execute(
            "select confirmed_flush_lsn >= %s::pg_lsn from pg_replication_slots where slot_name = %s",
            (target, slot_name),
        ).fetchone()
        if row and row[0]:
            return time.monotonic() - start
        time.sleep(0.5)
    return None


def describe(lag: SlotLag | None) -> str:
    """One short piece of text for the progress line, e.g. 'slot lag=96 kB retained=410 kB'."""
    if lag is None:
        return f"slot {SLOT_NAME} missing (run scripts/register_connector.sh)"
    text = f"slot lag={_size(lag.lag_bytes)} retained={_size(lag.retained_bytes)}"
    if not lag.active:
        text += " INACTIVE (Debezium not connected: WAL is piling up)"
    if lag.wal_status != "reserved":
        text += f" wal_status={lag.wal_status}"
    return text


def _size(n: int) -> str:
    """Bytes as something readable: 512 B, 96 kB, 3.2 MB."""
    if n < 1024:
        return f"{n} B"
    if n < 1024 * 1024:
        return f"{n / 1024:.0f} kB"
    return f"{n / 1024 / 1024:.1f} MB"
