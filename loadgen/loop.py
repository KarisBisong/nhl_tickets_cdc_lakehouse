"""The loop: lets the pretend shoppers loose.

Every tick it rolls the dice to pick an action (using the weights in actions.ACTIONS), runs it,
then waits just long enough to keep to --rate. It stops at --duration or when you press Ctrl+C,
and keeps score of what happened.
"""

import random
import time
from collections import Counter
from dataclasses import dataclass, field

import psycopg

from loadgen.actions import ACTIONS
from loadgen.debezium_lag import SlotLag, describe, slot_lag

REPORT_EVERY_SECONDS = 5  # how often to print a progress line
MAX_BEHIND_SECONDS = 1.0  # if we fall this far behind schedule, stop trying to catch up (see run())


@dataclass
class Stats:
    """The scoreboard. A dataclass is a class that's mostly a bundle of named values."""

    started: float = field(default_factory=time.monotonic)  # when the run began
    ended: float | None = None  # when the loop stopped (None while it's still running)
    done: Counter = field(default_factory=Counter)     # action name -> times it changed something
    skipped: Counter = field(default_factory=Counter)  # action name -> times there was nothing to do
    errors: Counter = field(default_factory=Counter)   # action name -> times the database said no
    peak_lag_bytes: int = 0  # the highest slot lag seen during the run (for the summary)

    def elapsed(self) -> float:
        # Once the run has ended, stop the clock, so waiting for Debezium afterwards doesn't count.
        return (self.ended or time.monotonic()) - self.started

    def rate(self) -> float:
        """Changes per second actually achieved (only actions that changed something count)."""
        return sum(self.done.values()) / max(self.elapsed(), 1e-9)


def run(conn: psycopg.Connection, rng: random.Random, rate: float, duration: float | None = None) -> Stats:
    """Run actions at `rate` per second until `duration` seconds pass (None = until Ctrl+C)."""
    names = list(ACTIONS)
    # cum_weights = running totals of the weights: [40, 55, 67, ...]. Working them out once here
    # saves rng.choices from adding them up again on every single tick.
    cum_weights = []
    total = 0.0
    for _, weight in ACTIONS.values():
        total += weight
        cum_weights.append(total)

    interval = 1.0 / rate  # e.g. rate 50 -> one action every 0.02 seconds
    stats = Stats()
    # time.monotonic() is a stopwatch: it only goes forward, even if the computer's clock is changed.
    next_tick = time.monotonic()
    next_report = next_tick + REPORT_EVERY_SECONDS
    deadline = next_tick + duration if duration is not None else None

    try:
        while deadline is None or time.monotonic() < deadline:
            # 1. Pull a marble from the bag
            name = rng.choices(names, cum_weights=cum_weights)[0]
            action, _ = ACTIONS[name]

            # 2. Run it and keep score
            try:
                if action(conn, rng):
                    stats.done[name] += 1
                else:
                    # Nothing to act on, so nothing changed: pull another marble straight away
                    # instead of wasting the tick. That keeps --rate = real changes per second.
                    # (schedule_game always succeeds, so this can't loop forever.)
                    stats.skipped[name] += 1
                    continue
            except psycopg.OperationalError:
                raise  # the connection itself is broken (database stopped): no point carrying on
            except psycopg.Error as e:
                # The database refused this one change (e.g. a constraint). The transaction was
                # rolled back by `with conn.transaction()`, so nothing half-done was saved: count it, move on.
                stats.errors[name] += 1
                print(f"  ! {name}: {type(e).__name__}: {e}".splitlines()[0])

            # 3. Every few seconds, print progress
            now = time.monotonic()
            if now >= next_report:
                _progress(conn, stats)
                next_report += REPORT_EVERY_SECONDS

            # 4. Wait until the next tick.
            # We add `interval` to the *planned* time, not to "now". If an action took 5 ms, we sleep
            # 5 ms less, so small delays don't pile up and the rate stays accurate over a long run.
            next_tick += interval
            sleep_for = next_tick - now
            if sleep_for > 0:
                time.sleep(sleep_for)
            elif -sleep_for > MAX_BEHIND_SECONDS:
                # The database can't keep up with this rate. Don't fire a burst of actions to
                # "catch up"; just carry on from now. The progress line will show the real rate.
                next_tick = now
    except KeyboardInterrupt:
        # Ctrl+C: stop the loop. If it landed mid-action, that transaction was rolled back,
        # so the database is never left half-changed.
        print("\nstopped (Ctrl+C)")

    stats.ended = time.monotonic()
    return stats


def _progress(conn: psycopg.Connection, stats: Stats) -> None:
    done = sum(stats.done.values())
    print(f"  {stats.elapsed():6.0f}s  changes={done:<7} rate={stats.rate():6.1f}/s  "
          f"skipped={sum(stats.skipped.values())}  errors={sum(stats.errors.values())}  "
          f"{describe(_read_lag(conn, stats))}")


def _read_lag(conn: psycopg.Connection, stats: Stats) -> SlotLag | None:
    """Read the slot lag and remember the highest value seen."""
    lag = slot_lag(conn)
    if lag is not None:
        stats.peak_lag_bytes = max(stats.peak_lag_bytes, lag.lag_bytes)
    return lag


def summary(stats: Stats) -> str:
    """A table of what each action did, for the end of the run."""
    lines = [f"{'action':<18}{'done':>8}{'skipped':>9}{'errors':>8}"]
    for name in ACTIONS:  # same order as the weights table
        lines.append(f"{name:<18}{stats.done[name]:>8}{stats.skipped[name]:>9}{stats.errors[name]:>8}")
    lines.append(f"{'total':<18}{sum(stats.done.values()):>8}{sum(stats.skipped.values()):>9}"
                 f"{sum(stats.errors.values()):>8}")
    lines.append(f"ran {stats.elapsed():.1f}s at {stats.rate():.1f} changes/s")
    lines.append(f"peak slot lag {stats.peak_lag_bytes / 1024:.0f} kB")
    return "\n".join(lines)
