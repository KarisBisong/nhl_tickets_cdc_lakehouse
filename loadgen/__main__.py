"""Entry point: python -m loadgen --rate 50 --duration 600 --seed 42

This is the start button. `python -m loadgen` runs this file.
"""

import argparse  # turns command-line options like --rate 50 into Python values
import random  # dice rolls

from loadgen.connection import connect
from loadgen.debezium_lag import wait_caught_up
from loadgen.loop import run, summary
from loadgen.starting_data import add_starting_data

# Debezium confirms every 5 s (OFFSET_FLUSH_INTERVAL_MS in compose.yaml), so 30 s is plenty when healthy.
CATCH_UP_TIMEOUT_SECONDS = 30


def parse_args() -> argparse.Namespace:
    """Read the options you typed after `python -m loadgen` and check they make sense."""
    parser = argparse.ArgumentParser(
        prog="loadgen",
        description="Generate a realistic ticket-marketplace workload against the OLTP Postgres.",
    )

    # How busy the shop is: actions per second. type=float turns the text "50" into the number 50.0.
    parser.add_argument("--rate", type=float, default=10.0,
                        help="changes per second (default: 10)")
    # How long the shop stays open, in seconds. None = until you press Ctrl+C.
    parser.add_argument("--duration", type=float, default=None,
                        help="seconds to run; omit to run until Ctrl+C")
    # The "dice seed". Same seed = the dice roll the same numbers = the same run every time.
    parser.add_argument("--seed", type=int, default=None,
                        help="random seed, for a reproducible run")
    args = parser.parse_args()

    # A rate of 0 makes no sense (and would divide by zero later), so stop with a clear message.
    if args.rate <= 0:
        parser.error("--rate must be greater than 0")
    return args


def main() -> None:
    args = parse_args()

    # Make ONE set of dice for the whole run, and pass it to everything that needs randomness.
    # That's what makes --seed work: every random choice comes from these same dice.
    rng = random.Random(args.seed)

    # Open the notebook; "with" closes it again automatically when the block ends.
    with connect() as conn:
        # Stock the shop (games, customers, seats). Returns how many rows it added per table.
        inserted = add_starting_data(conn, rng)
        print(f"rate={args.rate}/s duration={args.duration or 'until Ctrl+C'} seed={args.seed}")
        print("seeded: " + ", ".join(f"{table}={n}" for table, n in inserted.items()))

        # Open the shop: run actions until --duration is up or Ctrl+C
        stats = run(conn, rng, args.rate, args.duration)

        # The shop is closed. Did Debezium pick up everything? Wait for it to confirm the last change.
        print("waiting for Debezium to confirm every change...")
        try:
            caught_up = wait_caught_up(conn, timeout=CATCH_UP_TIMEOUT_SECONDS)
        except KeyboardInterrupt:
            caught_up = None

    print(summary(stats))
    if caught_up is None:
        print(f"Debezium did NOT confirm every change within {CATCH_UP_TIMEOUT_SECONDS}s: check the connector")
    else:
        print(f"Debezium confirmed every change {caught_up:.1f}s after the run ended")


# This line is true only when the file is run as a program (python -m loadgen),
# not when another file imports it (like a test). So main() runs only when you mean it to.
if __name__ == "__main__":
    main()
