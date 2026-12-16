"""Starting data, so the workload has games to sell, customers to update and listings to reprice.

Safe to re-run: each function tops up to a target instead of inserting blindly.
Seed rows are captured by CDC like any other insert (op "c" on the topics).

In plain words: this stocks the empty shop before it opens. Running it a second time
doesn't double the stock; it only fills what's missing.
"""

import random
from datetime import UTC, datetime, time, timedelta

import psycopg

from loadgen import fake_data

# How much stock the shop starts with.
GAMES = 40
CUSTOMERS = 200
LISTINGS_PER_GAME = 15
FIRST_GAME_ID = 2026020001  # NHL format: season 2026, type 02 (regular season), game 0001


def seed_games(conn: psycopg.Connection, rng: random.Random) -> int:
    """Schedule GAMES games, one every 1-2 days at 7 pm UTC. Returns how many were inserted."""
    # Ask the database for the 6 team codes: ["BOS", "EDM", "MTL", ...]. row[0] = first column of each row.
    teams = [row[0] for row in conn.execute("select team_abbrev from teams order by team_abbrev")]
    # The first game is tomorrow at 19:00 (7 pm), UTC time.
    first_night = datetime.combine(datetime.now(UTC).date() + timedelta(days=1), time(19), UTC)

    # Build the 40 games as a list first, then send them all at once.
    rows, day = [], 0
    for i in range(GAMES):
        home, away = rng.sample(teams, 2)  # two different teams (a team can't play itself)
        rows.append((FIRST_GAME_ID + i, home, away, first_night + timedelta(days=day)))
        day += rng.choice([1, 2])  # next game is 1 or 2 days later

    with conn.cursor() as cur:
        # executemany = run this INSERT once per row, sent to the database in one go (fast).
        # The %s are blanks that psycopg fills in safely from each row.
        # "on conflict do nothing": if game 2026020001 already exists, skip it. That's why re-running is safe.
        cur.executemany(
            """insert into games (game_id, home_team, away_team, starts_at)
               values (%s, %s, %s, %s)
               on conflict (game_id) do nothing""",
            rows,
        )
        return cur.rowcount  # how many rows were really inserted (skipped ones don't count)


def seed_customers(conn: psycopg.Connection, rng: random.Random) -> int:
    """Top up to CUSTOMERS customers. Returns how many were inserted."""
    # "Top up": if there are already 180 customers, add 20. If there are 200 or more, add 0.
    existing = conn.execute("select count(*) from customers").fetchone()[0]
    missing = max(CUSTOMERS - existing, 0)
    teams = [row[0] for row in conn.execute("select team_abbrev from teams")]

    rows = []
    for _ in range(missing):
        full_name, email = fake_data.person(rng)
        # 7 out of 10 people have a favourite team; the rest get None (empty).
        favourite = rng.choice(teams) if rng.random() < 0.7 else None
        rows.append((email, full_name, favourite))

    with conn.cursor() as cur:
        cur.executemany(
            """insert into customers (email, full_name, favourite_team)
               values (%s, %s, %s)
               on conflict (email) do nothing""",  # emails must be unique: skip any repeat
            rows,
        )
        return cur.rowcount


def seed_listings(conn: psycopg.Connection, rng: random.Random) -> int:
    """Give every game that has no listings LISTINGS_PER_GAME of them. Returns how many were inserted."""
    # Find games with zero seats for sale. "not exists (...)" = "there is no listing for this game".
    empty_games = [
        row[0]
        for row in conn.execute(
            """select g.game_id from games g
               where not exists (select 1 from listings l where l.game_id = g.game_id)
               order by g.game_id"""
        )
    ]

    # For each empty game, invent 15 seats. *fake_data.seat(rng) unpacks (section, row, count, price) into the row.
    rows = [(game_id, *fake_data.seat(rng)) for game_id in empty_games for _ in range(LISTINGS_PER_GAME)]

    with conn.cursor() as cur:
        cur.executemany(
            """insert into listings (game_id, section, seat_row, seat_count, price_cents)
               values (%s, %s, %s, %s, %s)""",
            rows,
        )
        return cur.rowcount


def add_starting_data(conn: psycopg.Connection, rng: random.Random) -> dict[str, int]:
    """Run every seed step in one transaction, so a failure leaves nothing half-seeded.

    A transaction is "all or nothing": if listings fail, the games and customers are undone too.
    Returns something like {"games": 40, "customers": 200, "listings": 600}.
    """
    with conn.transaction():
        return {
            "games": seed_games(conn, rng),
            "customers": seed_customers(conn, rng),
            "listings": seed_listings(conn, rng),
        }
