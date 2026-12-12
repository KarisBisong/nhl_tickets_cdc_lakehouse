"""Entry point: python -m loadgen --rate 50 --duration 600 --seed 42"""

import argparse
import random

from loadgen.db import connect
from loadgen.seed import seed


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="loadgen",
        description="Generate a realistic ticket-marketplace workload against the OLTP Postgres.",
    )
    parser.add_argument("--rate", type=float, default=10.0,
                        help="changes per second (default: 10)")
    parser.add_argument("--duration", type=float, default=None,
                        help="seconds to run; omit to run until Ctrl+C")
    parser.add_argument("--seed", type=int, default=None,
                        help="random seed, for a reproducible run")
    args = parser.parse_args()

    if args.rate <= 0:
        parser.error("--rate must be greater than 0")
    return args


def main() -> None:
    args = parse_args()
    rng = random.Random(args.seed)  # one generator for the whole run: same --seed, same workload

    with connect() as conn:
        inserted = seed(conn, rng)

    print(f"rate={args.rate} duration={args.duration} seed={args.seed}")
    print("seeded: " + ", ".join(f"{table}={n}" for table, n in inserted.items()))


if __name__ == "__main__":
    main()
