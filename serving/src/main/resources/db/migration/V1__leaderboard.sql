-- Read-model of phase 3: one table per writer (DESIGN-phase3-serving §3.2). `driver` is written
-- only by the drivers.raw listener, `leaderboard` only by the position.raw one, so neither can
-- overwrite the other's columns and arrival order stops mattering. They are joined on read.

create table driver (
    session_key   bigint not null,
    driver_number int    not null,
    code          text,
    full_name     text,
    team_name     text,
    team_colour   text,
    primary key (session_key, driver_number)
);

create table leaderboard (
    session_key   bigint      not null,
    driver_number int         not null,
    position      int         not null,
    event_time    timestamptz not null,
    updated_at    timestamptz not null default now(),
    primary key (session_key, driver_number)
);

-- No indexes beyond the primary keys: 20 rows per session.
