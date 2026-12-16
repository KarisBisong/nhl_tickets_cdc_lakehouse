"""Fake but plausible marketplace data. Every function takes the run's Random, so a --seed reproduces it.

This file is the "make-believe" box: it invents people, seats and prices.
`rng` in every function is the run's dice (made once in __main__.py).
"""

import random
import unicodedata  # knows how letters like é are built, so we can remove the accent

# Names to mix and match: 20 first names x 20 last names = 400 combinations.
FIRST_NAMES = [
    "Alex", "Sam", "Jordan", "Taylor", "Morgan", "Casey", "Riley", "Jamie", "Avery", "Quinn",
    "Noah", "Emma", "Liam", "Olivia", "Lucas", "Chloe", "Nathan", "Léa", "Mathis", "Zoé",
]
LAST_NAMES = [
    "Tremblay", "Gagnon", "Roy", "Côté", "Bouchard", "Gauthier", "Morin", "Lavoie", "Fortin", "Gagné",
    "Smith", "Brown", "Wilson", "Martin", "Campbell", "Anderson", "Taylor", "Leblanc", "Kowalski", "Nguyen",
]

# Arena levels: lower bowl (100s) costs the most, upper bowl (300s) the least. Prices in cents, per seat.
# Each line is (first section number, cheapest price, most expensive price).
# 150_00 cents = $150.00. The underscore is only there to make the number easier to read.
LEVELS = [
    (100, 150_00, 400_00),  # close to the ice: $150-$400
    (200, 80_00, 200_00),   # middle:          $80-$200
    (300, 40_00, 120_00),   # up high:          $40-$120
]


def person(rng: random.Random) -> tuple[str, str]:
    """Return (full_name, email). The random suffix keeps emails unique (the column has a unique constraint).

    Example: ("Léa Côté", "lea.cote.9b810e76@example.com")
    """
    first, last = rng.choice(FIRST_NAMES), rng.choice(LAST_NAMES)  # pick one of each
    local = _ascii(f"{first}.{last}").lower()  # Léa Côté -> lea.cote
    # rng.getrandbits(32):08x = a random 8-character code like 9b810e76, so two "Liam Martin"s get different emails.
    # example.com is reserved for examples: these emails can never reach a real person.
    return f"{first} {last}", f"{local}.{rng.getrandbits(32):08x}@example.com"


def _ascii(text: str) -> str:
    """Drop accents: split each accented letter into letter + accent mark (NFKD), then drop the marks.

    "é" becomes "e" + "´"; keeping only plain (ASCII) characters throws the "´" away.
    The leading underscore in the name means "only used inside this file".
    """
    return unicodedata.normalize("NFKD", text).encode("ascii", "ignore").decode()


def seat(rng: random.Random) -> tuple[str, str, int, int]:
    """Return (section, seat_row, seat_count, price_cents) for a new listing.

    Example: ("214", "C", 2, 16500)  -> section 214, row C, 2 seats, $165 each
    """
    base, low, high = rng.choice(LEVELS)            # pick a level of the arena
    section = str(base + rng.randint(1, 30))        # e.g. 200 + 14 = section "214"
    seat_row = rng.choice("ABCDEFGHJKLMNPQRST")     # no I or O, like most arenas (they look like 1 and 0)
    seat_count = rng.choice([1, 2, 2, 2, 3, 4, 4])  # pairs are the most common (2 appears 3 times)
    price_cents = rng.randrange(low, high, 100)     # whole dollars: steps of 100 cents
    return section, seat_row, seat_count, price_cents
