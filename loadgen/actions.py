"""One function per business event. Each runs in its own transaction and returns True if it changed something.

An action returns False when there is nothing to act on (no pending orders to pay, for example);
the loop then counts it as skipped instead of failing.

In plain words: these are the 12 things a pretend person can do in the ticket shop.
Every action follows the same recipe:
    1. open a transaction       (with conn.transaction():)  "start a page of changes"
    2. pick something at random (_pick)                       "which customer? which seat?"
    3. if there's nothing to pick, return False               "nothing to do this time"
    4. change the database      (insert / update / delete)
    5. leave the "with" block   -> the transaction commits    "save the page"
    6. return True                                            "I did something"
Each saved transaction becomes events on the Redpanda topics: c = created, u = updated, d = deleted.
"""

import random
from collections.abc import Callable

import psycopg

from loadgen import fake_data

PENDING_TIMEOUT_SECONDS = 30  # pending orders older than this are hard-deleted (tombstones downstream)

# A "type hint" that describes what every action looks like:
# takes (connection, dice) and returns True/False. Used by the ACTIONS table at the bottom.
Action = Callable[[psycopg.Connection, random.Random], bool]


def _pick(conn: psycopg.Connection, rng: random.Random, table: str, key: str, where: str = "true") -> int | None:
    """Pick a random row's key, reproducibly.

    `order by random()` would use Postgres's random generator, which --seed does not control, and it
    sorts the whole table. Instead: draw a number between the smallest and largest key in Python,
    then take the first key at or above it (an index lookup).
    table, key and where are constants from this module, never user input, so formatting them is safe.

    Example: _pick(conn, rng, "listings", "listing_id", "status = 'active'")
      -> listings that are for sale have ids 3 to 640
      -> the dice roll 217
      -> the first for-sale listing with id 217 or higher is 219 -> returns 219
    Returns None if no row matches (for example, nothing is for sale).
    """
    # Step 1: smallest and largest id among the matching rows
    lo, hi = conn.execute(f"select min({key}), max({key}) from {table} where {where}").fetchone()
    if lo is None:  # no matching rows at all
        return None
    # Step 2: roll a number in that range with OUR dice (so --seed controls it)
    target = rng.randint(lo, hi)
    # Step 3: the first matching row at or after that number
    row = conn.execute(
        f"select {key} from {table} where {where} and {key} >= %s order by {key} limit 1", (target,)
    ).fetchone()
    return row[0] if row else None


# --- customers ---------------------------------------------------------------------------------


def sign_up(conn: psycopg.Connection, rng: random.Random) -> bool:
    """A new person makes an account.  CDC: c on customers."""
    full_name, email = fake_data.person(rng)
    teams = [r[0] for r in conn.execute("select team_abbrev from teams order by team_abbrev")]
    favourite = rng.choice(teams) if rng.random() < 0.7 else None  # 70% have a favourite team
    with conn.transaction():
        # "on conflict do nothing": if this email already exists, insert nothing instead of failing.
        # That happens when you rerun with the same --seed: the dice roll the same "random" emails again.
        inserted = conn.execute(
            """insert into customers (email, full_name, favourite_team) values (%s, %s, %s)
               on conflict (email) do nothing""",
            (email, full_name, favourite),
        ).rowcount
    return inserted == 1  # False (skipped) if the email was taken


def upgrade_tier(conn: psycopg.Connection, rng: random.Random) -> bool:
    """bronze -> silver -> gold. The SCD2 customer dimension (M4) is built from these updates.

    Like levelling up in a game. Later (M4), the lakehouse remembers every level a customer
    was at and when, so we can ask "what level was this person when they bought tickets?"
    CDC: u on customers (with the old tier in "before" and the new tier in "after").
    """
    with conn.transaction():
        # Pick anyone who isn't gold yet (gold can't go higher)
        customer_id = _pick(conn, rng, "customers", "customer_id", "loyalty_tier <> 'gold'")
        if customer_id is None:
            return False
        # "case": if bronze, become silver; otherwise (silver) become gold
        conn.execute(
            """update customers
               set loyalty_tier = case loyalty_tier when 'bronze' then 'silver' else 'gold' end
               where customer_id = %s""",
            (customer_id,),
        )
    return True


def erase_customer(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Erasure request: hard-delete the customer. Their orders and order items go with them (on delete cascade).

    Someone says "delete me". Privacy law says their data must really be gone, everywhere,
    including in the lakehouse later (that's tested in M6).
    CDC: d on customers, and d on their orders and order_items too.
    """
    with conn.transaction():
        customer_id = _pick(conn, rng, "customers", "customer_id")
        if customer_id is None:
            return False
        # Seats held by their pending orders go back on sale
        # (they hadn't paid yet, so those seats shouldn't stay "sold" forever)
        conn.execute(
            """update listings set status = 'active'
               where listing_id in (select oi.listing_id from order_items oi join orders o using (order_id)
                                    where o.customer_id = %s and o.status = 'pending')""",
            (customer_id,),
        )
        # Deleting the customer makes Postgres delete their orders and order_items too
        # ("on delete cascade" in sql/create_tables.sql), like pulling a thread.
        conn.execute("delete from customers where customer_id = %s", (customer_id,))
    return True


# --- games -------------------------------------------------------------------------------------


def schedule_game(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Add a game after the last one, so the season never runs out of games to sell.  CDC: c on games."""
    teams = [r[0] for r in conn.execute("select team_abbrev from teams order by team_abbrev")]
    home, away = rng.sample(teams, 2)  # two different teams
    with conn.transaction():
        # New game id = the biggest id + 1; new date = one day after the last game
        conn.execute(
            """insert into games (game_id, home_team, away_team, starts_at)
               select max(game_id) + 1, %s, %s, max(starts_at) + interval '1 day' from games""",
            (home, away),
        )
    return True


def finish_game(conn: psycopg.Connection, rng: random.Random) -> bool:
    """The next scheduled game ends (or, 1 time in 10, is postponed). Its unsold seats are withdrawn.

    CDC: u on games (status changes), u on listings (unsold seats taken off sale).
    """
    status = "postponed" if rng.random() < 0.1 else "final"
    with conn.transaction():
        # The earliest game that hasn't been played yet
        row = conn.execute(
            "select game_id from games where status = 'scheduled' order by starts_at, game_id limit 1"
        ).fetchone()
        if row is None:
            return False
        conn.execute("update games set status = %s where game_id = %s", (status, row[0]))
        if status == "final":
            # Nobody can buy seats for a game that's over
            conn.execute(
                "update listings set status = 'withdrawn' where game_id = %s and status = 'active'", (row[0],)
            )
    return True


# --- listings ----------------------------------------------------------------------------------


def list_seats(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Someone puts new seats up for sale for an upcoming game.  CDC: c on listings."""
    with conn.transaction():
        game_id = _pick(conn, rng, "games", "game_id", "status = 'scheduled'")
        if game_id is None:
            return False
        # *fake_data.seat(rng) fills in section, row, seat count and price
        conn.execute(
            "insert into listings (game_id, section, seat_row, seat_count, price_cents) values (%s, %s, %s, %s, %s)",
            (game_id, *fake_data.seat(rng)),
        )
    return True


def change_price(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Dynamic pricing: move an active listing's price by up to 15% either way, in whole dollars.

    The most common action. Example: $180 x 0.92 = $165.60 -> rounded to $166.
    CDC: u on listings, with the old price in "before" and the new one in "after".
    """
    factor = rng.uniform(0.85, 1.15)  # somewhere between 15% cheaper and 15% dearer
    with conn.transaction():
        listing_id = _pick(conn, rng, "listings", "listing_id", "status = 'active'")
        if listing_id is None:
            return False
        # price x factor, rounded to whole dollars (/100, round, *100), never below $1 (greatest(100, ...))
        conn.execute(
            """update listings set price_cents = greatest(100, round(price_cents * %s / 100) * 100)
               where listing_id = %s""",
            (factor, listing_id),
        )
    return True


def withdraw_listing(conn: psycopg.Connection, rng: random.Random) -> bool:
    """A seller changes their mind and takes seats off sale.  CDC: u on listings."""
    with conn.transaction():
        listing_id = _pick(conn, rng, "listings", "listing_id", "status = 'active'")
        if listing_id is None:
            return False
        conn.execute("update listings set status = 'withdrawn' where listing_id = %s", (listing_id,))
    return True


# --- orders ------------------------------------------------------------------------------------


def place_order(conn: psycopg.Connection, rng: random.Random) -> bool:
    """A customer buys one listing, sometimes two from the same game. The seats are held (status 'sold').

    The order starts as "pending" (not paid yet). Later, pay_order pays it or timeout_pending throws it away.
    CDC: c on orders, c on order_items (one per listing), u on listings (active -> sold).
    """
    with conn.transaction():
        # Who's buying, and which seats
        customer_id = _pick(conn, rng, "customers", "customer_id")
        first = _pick(conn, rng, "listings", "listing_id", "status = 'active'")
        if customer_id is None or first is None:
            return False

        listing_ids = [first]
        # 3 times in 10, also grab a second listing for the same game (e.g. buying for a group)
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

        # Look up how many seats and what price for each listing, then add up the bill
        items = conn.execute(
            "select listing_id, seat_count, price_cents from listings where listing_id = any(%s)", (listing_ids,)
        ).fetchall()
        total = sum(seat_count * price for _, seat_count, price in items)

        # Create the order. "returning order_id" hands back the id Postgres just gave it.
        order_id = conn.execute(
            "insert into orders (customer_id, total_cents) values (%s, %s) returning order_id",
            (customer_id, total),
        ).fetchone()[0]
        # One order_items row per listing in the order: the receipt lines
        with conn.cursor() as cur:
            cur.executemany(
                "insert into order_items (order_id, listing_id, seat_count, price_cents) values (%s, %s, %s, %s)",
                [(order_id, *item) for item in items],
            )
        # Hold the seats so nobody else can buy them
        conn.execute("update listings set status = 'sold' where listing_id = any(%s)", (listing_ids,))
    return True


def pay_order(conn: psycopg.Connection, rng: random.Random) -> bool:
    """A shopper pays for a pending order.  CDC: u on orders (pending -> paid)."""
    with conn.transaction():
        order_id = _pick(conn, rng, "orders", "order_id", "status = 'pending'")
        if order_id is None:
            return False
        conn.execute("update orders set status = 'paid' where order_id = %s", (order_id,))
    return True


def refund_order(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Refund a paid order; its seats go back on sale.

    CDC: u on orders (paid -> refunded), u on listings (sold -> active).
    """
    with conn.transaction():
        order_id = _pick(conn, rng, "orders", "order_id", "status = 'paid'")
        if order_id is None:
            return False
        conn.execute("update orders set status = 'refunded' where order_id = %s", (order_id,))
        # Every listing that was in this order goes back on sale
        conn.execute(
            """update listings set status = 'active'
               where listing_id in (select listing_id from order_items where order_id = %s)""",
            (order_id,),
        )
    return True


def timeout_pending(conn: psycopg.Connection, rng: random.Random) -> bool:
    """Hard-delete up to 5 pending orders older than the timeout. Their order items are deleted by the cascade.

    Someone grabbed seats but never paid. After 30 seconds the shop throws the order away.
    This is the "delete" that polling-based pipelines miss: the row is simply gone.
    CDC: d on orders, d on order_items, u on listings (seats back on sale).
    """
    with conn.transaction():
        # Find up to 5 orders that are still pending and were created more than 30 seconds ago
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
        # Put their seats back on sale first (we need order_items to find them, and the delete removes those)
        conn.execute(
            "update listings set status = 'active' where listing_id in "
            "(select listing_id from order_items where order_id = any(%s))",
            (expired,),
        )
        # Delete the orders; their order_items disappear with them (cascade)
        conn.execute("delete from orders where order_id = any(%s)", (expired,))
    return True


# Relative weights: how often each action is picked. Price changes dominate, as on a real resale marketplace.
# Think of a bag of marbles: 40 marbles say "change_price", 1 says "erase_customer".
# The loop (Step 4) pulls one marble per tick, so change_price happens about 40 times as often as erase_customer.
# The numbers don't have to add up to 100; only how big they are compared with each other matters.
# Two balances to keep when changing them, or long runs go lopsided:
#   - list_seats must outpace place_order, or the shop sells out and there is nothing left to buy or reprice.
#   - place_order must outpace pay_order, so some orders are never paid and timeout_pending has orders to delete.
ACTIONS: dict[str, tuple[Action, float]] = {
    "change_price": (change_price, 40),
    "place_order": (place_order, 10),
    "pay_order": (pay_order, 7),
    "list_seats": (list_seats, 15),
    "sign_up": (sign_up, 6),
    "upgrade_tier": (upgrade_tier, 5),
    "timeout_pending": (timeout_pending, 4),
    "refund_order": (refund_order, 3),
    "withdraw_listing": (withdraw_listing, 2),
    "erase_customer": (erase_customer, 1),
    "schedule_game": (schedule_game, 0.2),
    "finish_game": (finish_game, 0.2),
}
