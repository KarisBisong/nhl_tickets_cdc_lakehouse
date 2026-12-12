"""One function per business event. Each runs in its own transaction and returns True if it changed something.

An action returns False when there is nothing to act on (no pending orders to pay, for example);
the loop then counts it as skipped instead of failing.
"""

import random
from collections.abc import Callable

import psycopg

from loadgen import fake

PENDING_TIMEOUT_SECONDS = 30  # pending orders older than this are hard-deleted (tombstones downstream)

Action = Callable[[psycopg.Connection, random.Random], bool]


def _pick(conn: psycopg.Connection, rng: random.Random, table: str, key: str, where: str = "true") -> int | None:
    """Pick a random row's key, reproducibly.

    `order by random()` would use Postgres's random generator, which --seed does not control, and it
    sorts the whole table. Instead: draw a number between the smallest and largest key in Python,
    then take the first key at or above it (an index lookup).
    table, key and where are constants from this module, never user input, so formatting them is safe.
    """
    lo, hi = conn.execute(f"select min({key}), max({key}) from {table} where {where}").fetchone()
    if lo is None:
        return None
    target = rng.randint(lo, hi)
    row = conn.execute(
        f"select {key} from {table} where {where} and {key} >= %s order by {key} limit 1", (target,)
    ).fetchone()
    return row[0] if row else None


# --- customers ---------------------------------------------------------------------------------


def sign_up(conn: psycopg.Connection, rng: random.Random) -> bool:
    full_name, email = fake.person(rng)
    teams = [r[0] for r in conn.execute("select team_abbrev from teams order by team_abbrev")]
    favourite = rng.choice(teams) if rng.random() < 0.7 else None
    with conn.transaction():
        conn.execute(
            "insert into customers (email, full_name, favourite_team) values (%s, %s, %s)",
            (email, full_name, favourite),
        )
    return True


def upgrade_tier(conn: psycopg.Connection, rng: random.Random) -> bool:
    """bronze -> silver -> gold. The SCD2 customer dimension (M4) is built from these updates."""
    with conn.transaction():
        customer_id = _pick(conn, rng, "customers", "customer_id", "loyalty_tier <> 'gold'")
        if customer_id is None:
            return False
        conn.execute(
            """update customers
               set loyalty_tier = case loyalty_tier when 'bronze' then 'silver' else 'gold' end
               where customer_id = %s""",
            (customer_id,),
        )
    return True


def erase_customer(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Erasure request: hard-delete the customer. Their orders and order items go with them (on delete cascade)."""
    with conn.transaction():
        customer_id = _pick(conn, rng, "customers", "customer_id")
        if customer_id is None:
            return False
        # Seats held by their pending orders go back on sale
        conn.execute(
            """update listings set status = 'active'
               where listing_id in (select oi.listing_id from order_items oi join orders o using (order_id)
                                    where o.customer_id = %s and o.status = 'pending')""",
            (customer_id,),
        )
        conn.execute("delete from customers where customer_id = %s", (customer_id,))
    return True


# --- games -------------------------------------------------------------------------------------


def schedule_game(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Add a game after the last one, so the season never runs out of games to sell."""
    teams = [r[0] for r in conn.execute("select team_abbrev from teams order by team_abbrev")]
    home, away = rng.sample(teams, 2)
    with conn.transaction():
        conn.execute(
            """insert into games (game_id, home_team, away_team, starts_at)
               select max(game_id) + 1, %s, %s, max(starts_at) + interval '1 day' from games""",
            (home, away),
        )
    return True


def finish_game(conn: psycopg.Connection, rng: random.Random) -> bool:
    """The next scheduled game ends (or, 1 time in 10, is postponed). Its unsold seats are withdrawn."""
    status = "postponed" if rng.random() < 0.1 else "final"
    with conn.transaction():
        row = conn.execute(
            "select game_id from games where status = 'scheduled' order by starts_at, game_id limit 1"
        ).fetchone()
        if row is None:
            return False
        conn.execute("update games set status = %s where game_id = %s", (status, row[0]))
        if status == "final":
            conn.execute(
                "update listings set status = 'withdrawn' where game_id = %s and status = 'active'", (row[0],)
            )
    return True


# --- listings ----------------------------------------------------------------------------------


def list_seats(conn: psycopg.Connection, rng: random.Random) -> bool:
    with conn.transaction():
        game_id = _pick(conn, rng, "games", "game_id", "status = 'scheduled'")
        if game_id is None:
            return False
        conn.execute(
            "insert into listings (game_id, section, seat_row, seat_count, price_cents) values (%s, %s, %s, %s, %s)",
            (game_id, *fake.seat(rng)),
        )
    return True


def change_price(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Dynamic pricing: move an active listing's price by up to 15% either way, in whole dollars."""
    factor = rng.uniform(0.85, 1.15)
    with conn.transaction():
        listing_id = _pick(conn, rng, "listings", "listing_id", "status = 'active'")
        if listing_id is None:
            return False
        conn.execute(
            """update listings set price_cents = greatest(100, round(price_cents * %s / 100) * 100)
               where listing_id = %s""",
            (factor, listing_id),
        )
    return True


def withdraw_listing(conn: psycopg.Connection, rng: random.Random) -> bool:
    with conn.transaction():
        listing_id = _pick(conn, rng, "listings", "listing_id", "status = 'active'")
        if listing_id is None:
            return False
        conn.execute("update listings set status = 'withdrawn' where listing_id = %s", (listing_id,))
    return True


# --- orders ------------------------------------------------------------------------------------


def place_order(conn: psycopg.Connection, rng: random.Random) -> bool:
    """A customer buys one listing, sometimes two from the same game. The seats are held (status 'sold')."""
    with conn.transaction():
        customer_id = _pick(conn, rng, "customers", "customer_id")
        first = _pick(conn, rng, "listings", "listing_id", "status = 'active'")
        if customer_id is None or first is None:
            return False

        listing_ids = [first]
        if rng.random() < 0.3:
            second = conn.execute(
                """select listing_id from listings
                   where status = 'active' and listing_id <> %s
                     and game_id = (select game_id from listings where listing_id = %s)
                   order by listing_id limit 1""",
                (first, first),
            ).fetchone()
            if second:
                listing_ids.append(second[0])

        items = conn.execute(
            "select listing_id, seat_count, price_cents from listings where listing_id = any(%s)", (listing_ids,)
        ).fetchall()
        total = sum(seat_count * price for _, seat_count, price in items)

        order_id = conn.execute(
            "insert into orders (customer_id, total_cents) values (%s, %s) returning order_id",
            (customer_id, total),
        ).fetchone()[0]
        with conn.cursor() as cur:
            cur.executemany(
                "insert into order_items (order_id, listing_id, seat_count, price_cents) values (%s, %s, %s, %s)",
                [(order_id, *item) for item in items],
            )
        conn.execute("update listings set status = 'sold' where listing_id = any(%s)", (listing_ids,))
    return True


def pay_order(conn: psycopg.Connection, rng: random.Random) -> bool:
    with conn.transaction():
        order_id = _pick(conn, rng, "orders", "order_id", "status = 'pending'")
        if order_id is None:
            return False
        conn.execute("update orders set status = 'paid' where order_id = %s", (order_id,))
    return True


def refund_order(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Refund a paid order; its seats go back on sale."""
    with conn.transaction():
        order_id = _pick(conn, rng, "orders", "order_id", "status = 'paid'")
        if order_id is None:
            return False
        conn.execute("update orders set status = 'refunded' where order_id = %s", (order_id,))
        conn.execute(
            """update listings set status = 'active'
               where listing_id in (select listing_id from order_items where order_id = %s)""",
            (order_id,),
        )
    return True


def timeout_pending(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Hard-delete up to 5 pending orders older than the timeout. Their order items are deleted by the cascade."""
    with conn.transaction():
        expired = [
            r[0]
            for r in conn.execute(
                """select order_id from orders
                   where status = 'pending' and created_at < now() - make_interval(secs => %s)
                   order by order_id limit 5""",
                (PENDING_TIMEOUT_SECONDS,),
            )
        ]
        if not expired:
            return False
        conn.execute(
            "update listings set status = 'active' where listing_id in "
            "(select listing_id from order_items where order_id = any(%s))",
            (expired,),
        )
        conn.execute("delete from orders where order_id = any(%s)", (expired,))
    return True


# Relative weights: how often each action is picked. Price changes dominate, as on a real resale marketplace.
ACTIONS: dict[str, tuple[Action, float]] = {
    "change_price": (change_price, 40),
    "place_order": (place_order, 15),
    "pay_order": (pay_order, 12),
    "list_seats": (list_seats, 8),
    "sign_up": (sign_up, 6),
    "upgrade_tier": (upgrade_tier, 5),
    "timeout_pending": (timeout_pending, 4),
    "refund_order": (refund_order, 3),
    "withdraw_listing": (withdraw_listing, 3),
    "erase_customer": (erase_customer, 1),
    "schedule_game": (schedule_game, 0.5),
    "finish_game": (finish_game, 0.5),
}
