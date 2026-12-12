"""Fake but plausible marketplace data. Every function takes the run's Random, so a --seed reproduces it."""

import random
import unicodedata

FIRST_NAMES = [
    "Alex", "Sam", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Jamie", "Avery", "Quinn",
    "Noah", "Emma", "Liam", "Olivia", "Lucas", "Chloe", "Nathan", "Léa", "Mathis", "Zoé",
]
LAST_NAMES = [
    "Tremblay", "Gagnon", "Roy", "Côté", "Bouchard", "Gauthier", "Morin", "Lavoie", "Fortin", "Gagné",
    "Smith", "Brown", "Wilson", "Martin", "Campbell", "Anderson", "Taylor", "Leblanc", "Kowalski", "Nguyen",
]

# Arena levels: lower bowl (100s) costs the most, upper bowl (300s) the least. Prices in cents, per seat.
LEVELS = [
    (100, 150_00, 400_00),
    (200, 80_00, 200_00),
    (300, 40_00, 120_00),
]


def person(rng: random.Random) -> tuple[str, str]:
    """Return (full_name, email). The random suffix keeps emails unique (the column has a unique constraint)."""
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)
    local = _ascii(f"{first}.{last}").lower()  # Léa Côté -> lea.cote
    return f"{first} {last}", f"{local}.{rng.getrandbits(32):08x}@example.com"


def _ascii(text: str) -> str:
    """Drop accents: split each accented letter into letter + accent mark (NFKD), then drop the marks."""
    return unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()


def seat(rng: random.Random) -> tuple[str, str, int, int]:
    """Return (section, seat_row, seat_count, price_cents) for a new listing."""
    base, low, high = rng.choice(LEVELS)
    section = str(base + rng.randint(1, 30))
    seat_row = rng.choice("ABCDEFGHJKLMNPQRST")   # no I or O, like most arenas
    seat_count = rng.choice([1, 2, 2, 2, 3, 4, 4])  # pairs are the most common
    price_cents = rng.randrange(low, high, 100)     # whole dollars
    return section, seat_row, seat_count, price_cents
