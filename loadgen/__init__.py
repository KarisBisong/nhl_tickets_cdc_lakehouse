"""Load generator: a crowd of pretend shoppers, sellers and league staff making changes to the
ticket shop's database, so CDC has a steady stream of inserts, updates and deletes to capture.

How the files fit together:
    __main__.py  the start button: reads your options (--rate, --seed...) and runs everything
    db.py        opens the door to the database
    fake.py      makes up names, emails, seats and prices
    seed.py      stocks the empty shop before it opens (games, customers, seats)
    actions.py   the 12 things a pretend person can do in the shop
"""
