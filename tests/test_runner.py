"""Unit tests for the loop. No database: the 12 real actions are swapped for tiny pretend ones.

`monkeypatch` is a pytest helper that replaces something for one test, then puts it back.
Run just these with:  pytest -m "not integration"
"""

import random
from collections import Counter

import psycopg
import pytest

from loadgen import runner
from loadgen.actions import ACTIONS


def works(conn, rng):
    return True


def nothing_to_do(conn, rng):
    return False


def refused(conn, rng):
    raise psycopg.errors.UniqueViolation("duplicate")


def disconnected(conn, rng):
    raise psycopg.OperationalError("server closed the connection")


def run_with(monkeypatch, actions, rate=200, duration=0.5):
    monkeypatch.setattr(runner, "ACTIONS", actions)
    return runner.run(conn=None, rng=random.Random(1), rate=rate, duration=duration)


def test_keeps_to_the_rate(monkeypatch):
    stats = run_with(monkeypatch, {"works": (works, 1)}, rate=100, duration=1)
    # 100/s for 1 s should be about 100. Never more; a slow CI machine may manage a few less.
    assert 80 <= stats.done["works"] <= 101


def test_picks_actions_by_weight(monkeypatch):
    picked = Counter()

    def record(name):
        def action(conn, rng):
            picked[name] += 1
            return True
        return action

    run_with(monkeypatch, {"common": (record("common"), 9), "rare": (record("rare"), 1)}, rate=1000, duration=1)
    assert picked["common"] > 4 * picked["rare"] > 0


def test_skipped_actions_do_not_use_up_the_rate(monkeypatch):
    stats = run_with(monkeypatch, {"works": (works, 1), "idle": (nothing_to_do, 1)}, rate=100, duration=1)
    assert stats.skipped["idle"] > 0
    assert stats.done["works"] >= 80  # still about 100 real changes, despite the skips


def test_a_refused_change_is_counted_and_the_run_continues(monkeypatch):
    stats = run_with(monkeypatch, {"works": (works, 1), "refused": (refused, 1)})
    assert stats.errors["refused"] > 0
    assert stats.done["works"] > 0


def test_a_lost_connection_stops_the_run(monkeypatch):
    with pytest.raises(psycopg.OperationalError):
        run_with(monkeypatch, {"disconnected": (disconnected, 1)})


def test_weights_keep_the_shop_in_balance():
    """Long runs go lopsided if these flip (see the comment above ACTIONS)."""
    weight = {name: w for name, (_, w) in ACTIONS.items()}
    assert weight["list_seats"] > weight["place_order"] > weight["pay_order"]
