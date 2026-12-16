"""Load generator: a crowd of pretend shoppers, sellers and league staff making changes to the
ticket shop's database, so CDC has a steady stream of inserts, updates and deletes to capture.

How the files fit together:
    __main__.py       the start button: reads your options (--rate, --seed...) and runs everything
    connection.py     opens the connection to the database (the database itself is Postgres, in Docker)
    starting_data.py  stocks the empty shop before it opens (games, customers, seats)
    fake_data.py      makes up names, emails, seats and prices
    actions.py        the 12 things a pretend person can do in the shop
    loop.py           picks an action over and over, at the speed you ask for
    debezium_lag.py   checks how far behind Debezium is
"""
