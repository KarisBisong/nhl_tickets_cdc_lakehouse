"""Starting data, so the workload has games to sell, customers to update and listings to reprice.

Safe to re-run: each function tops up to a target instead of inserting blindly.
Seed rows are captured by CDC like any other insert (op "c" on the topics).
"""

import random
from datetime import UTC, datetime, time, timedelta

import psycopg

from loadgen import fake

GAMES = 40
CUSTOMERS = 200
LISTINGS_PER_GAME = 15
FIRST_GAME_ID = 2026020001  # NHL format: season 2026, type 02 (regular season), game 0001


def seed_games(conn: psycopg.Connection, rng: random.Random) -> int:
    """Schedule GAMES games, one every 1-2 days at 7 pm UTC. Returns how many were inserted."""
    teams = [row[0] for row in conn.execute("select team_abbrev from teams order by team_abbrev")]
    first_night = datetime.combine(datetime.now(UTC).date() + timedelta(days=1), time(19), UTC)

    rows, day = [], 0
    for i in range(GAMES):
        home, away = rng.sample(teams, 2)  # two different teams
        rows.append((FIRST_GAME_ID + i, home, away, first_night + timedelta(days=day)))
        day += rng.choice([1, 2])

    with conn.cursor() as cur:
        cur.executemany(
            """insert into games (game_id, home_team, away_team, starts_at)
               values (%s, %s, %s, %s)
               on conflict (game_id) do nothing""",
            rows,
        )
        return cur.rowcount


def seed_customers(conn: psycopg.Connection, rng: random.Random) -> int:
    """Top up to CUSTOMERS customers. Returns how many were inserted."""
    existing = conn.execute("select count(*) from customers").fetchone()[0]
    missing = max(CUSTOMERS - existing, 0)
    teams = [row[0] for row in conn.execute("select team_abbrev from teams")]

    rows = []
    for _ in range(missing):
        full_name, email = fake.person(rng)
        favourite = rng.choice(teams) if rng.random() < 0.7 else None  # not everyone has a team
        rows.append((email, full_name, favourite))

    with conn.cursor() as cur:
        cur.executemany(
            """insert into customers (email, full_name, favourite_team)
               values (%s, %s, %s)
               on conflict (email) do nothing""",
            rows,
        )
        return cur.rowcount


def seed_listings(conn: psycopg.Connection, rng: random.Random) -> int:
    """Give every game that has no listings LISTINGS_PER_GAME of them. Returns how many were inserted."""
    empty_games = [
        row[0]
        for row in conn.execute(
            """select g.game_id from games g
               where not exists (select 1 from listings l where l.game_id = g.game_id)
               order by g.game_id"""
        )
    ]

    rows = [(game_id, *fake.seat(rng)) for game_id in empty_games for _ in range(LISTINGS_PER_GAME)]

    with conn.cursor() as cur:
        cur.executemany(
            """insert into listings (game_id, section, seat_row, seat_count, price_cents)
               values (%s, %s, %s, %s, %s)""",
            rows,
        )
        return cur.rowcount


def seed(conn: psycopg.Connection, rng: random.Random) -> dict[str, int]:
    """Run every seed step in one transaction, so a failure leaves nothing half-seeded."""
    with conn.transaction():
        return {
            "games": seed_games(conn, rng),
            "customers": seed_customers(conn, rng),
            "listings": seed_listings(conn, rng),
        }
