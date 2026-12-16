-- OLTP schema for the ticket marketplace (the CDC source).
-- Applied automatically on the first start of the Postgres container.
--
-- Design notes:
--   * Every table has a primary key: Debezium uses it as the Kafka message key,
--     which is what lets the lakehouse MERGE upserts and deletes per row.
--   * REPLICA IDENTITY FULL: update and delete events carry the full "before" row,
--     not just the key. Needed to audit changes (old price -> new price) downstream.
--   * updated_at is set by a trigger, never by the app, so it can be trusted
--     when comparing source and lakehouse (reconciliation).

create schema if not exists tickets;
set search_path to tickets;

create table teams (
    team_abbrev   text primary key,
    team_name     text not null,
    arena         text not null
);

create table customers (
    customer_id   bigint generated always as identity primary key,
    email         text not null unique,
    full_name     text not null,
    favourite_team text references teams (team_abbrev),
    -- Changes over time (bronze -> silver -> gold): the SCD2 dimension in the lakehouse tracks history
    loyalty_tier  text not null default 'bronze' check (loyalty_tier in ('bronze', 'silver', 'gold')),
    created_at    timestamptz not null default now(),
    updated_at    timestamptz not null default now()
);

create table games (
    game_id       bigint primary key,          -- NHL game id, e.g. 2026020412
    home_team     text not null references teams (team_abbrev),
    away_team     text not null references teams (team_abbrev),
    starts_at     timestamptz not null,
    status        text not null default 'scheduled' check (status in ('scheduled', 'final', 'postponed')),
    updated_at    timestamptz not null default now()
);

-- Seats offered for a game. Price changes often (dynamic pricing): a high-volume update stream.
create table listings (
    listing_id    bigint generated always as identity primary key,
    game_id       bigint not null references games (game_id),
    section       text not null,
    seat_row      text not null,
    seat_count    int not null check (seat_count > 0),
    price_cents   int not null check (price_cents > 0),
    status        text not null default 'active' check (status in ('active', 'sold', 'withdrawn')),
    created_at    timestamptz not null default now(),
    updated_at    timestamptz not null default now()
);

create table orders (
    order_id      bigint generated always as identity primary key,
    customer_id   bigint not null references customers (customer_id) on delete cascade,
    -- pending -> paid -> (refunded). Pending orders that time out are hard-deleted (tombstones downstream).
    status        text not null default 'pending' check (status in ('pending', 'paid', 'refunded')),
    total_cents   int not null default 0,
    created_at    timestamptz not null default now(),
    updated_at    timestamptz not null default now()
);

create table order_items (
    order_id      bigint not null references orders (order_id) on delete cascade,
    listing_id    bigint not null references listings (listing_id),
    seat_count    int not null check (seat_count > 0),
    price_cents   int not null check (price_cents > 0),   -- price at purchase time
    primary key (order_id, listing_id)
);

create index on listings (game_id);
create index on orders (customer_id);

-- updated_at maintained by the database
create function set_updated_at() returns trigger language plpgsql as $$
begin
    new.updated_at := now();
    return new;
end $$;

create trigger customers_updated_at before update on customers for each row execute function set_updated_at();
create trigger games_updated_at     before update on games     for each row execute function set_updated_at();
create trigger listings_updated_at  before update on listings  for each row execute function set_updated_at();
create trigger orders_updated_at    before update on orders    for each row execute function set_updated_at();

alter table teams       replica identity full;
alter table customers   replica identity full;
alter table games       replica identity full;
alter table listings    replica identity full;
alter table orders      replica identity full;
alter table order_items replica identity full;

-- Only these tables are captured. Debezium reads this publication (publication.autocreate.mode = disabled).
create publication tickets_cdc for table teams, customers, games, listings, orders, order_items;

-- Reference data
insert into teams (team_abbrev, team_name, arena) values
    ('MTL', 'Montréal Canadiens', 'Bell Centre'),
    ('TOR', 'Toronto Maple Leafs', 'Scotiabank Arena'),
    ('OTT', 'Ottawa Senators', 'Canadian Tire Centre'),
    ('BOS', 'Boston Bruins', 'TD Garden'),
    ('VGK', 'Vegas Golden Knights', 'T-Mobile Arena'),
    ('EDM', 'Edmonton Oilers', 'Rogers Place');
