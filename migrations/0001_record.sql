-- The record of calg serve: one place for proposals, ticks and declarations (PLAN 3, S4).
-- Ids are UUID v7 minted by the contract crate; times are UTC. No credential is ever stored here:
-- `connection.credential` is a reference (system:kind:value), never the secret.

CREATE TABLE person (
    id   uuid PRIMARY KEY,
    -- the LLDAP user name (D2)
    name text NOT NULL UNIQUE,
    -- the person's own bound on removals on our side in one run (M3b)
    removals integer NOT NULL DEFAULT 10 CHECK (removals >= 0),
    percent  integer NOT NULL DEFAULT 10 CHECK (percent BETWEEN 0 AND 100)
);

CREATE TABLE connection (
    id         uuid PRIMARY KEY,
    person     uuid NOT NULL REFERENCES person (id),
    provider   text NOT NULL CHECK (provider IN ('icloud', 'fastmail', 'caldav', 'google', 'microsoft')),
    login      text NOT NULL,
    state      text NOT NULL CHECK (state IN ('proposed', 'live', 'stopped')),
    state_at   timestamptz NOT NULL DEFAULT now(),
    state_by   text NOT NULL DEFAULT 'system',
    reason     text,
    -- a reference to where the secret is kept (system:kind:value); never the secret
    credential text,
    -- the CalDAV address of theirs (declared, or the provider's default)
    url        text,
    -- the declaration's name for this account (people.<name>.external.<key>), when declared
    key        text,
    last_run_at timestamptz,
    last_ok     boolean,
    -- why the last run failed (never a secret)
    last_error  text,
    UNIQUE (person, provider, login)
);

CREATE TABLE calendar (
    id         uuid PRIMARY KEY,
    person     uuid NOT NULL REFERENCES person (id),
    side       text NOT NULL CHECK (side IN ('ours', 'theirs')),
    connection uuid REFERENCES connection (id),
    url        text NOT NULL,
    name       text NOT NULL,
    kind       text NOT NULL CHECK (kind IN ('own', 'shared', 'external')),
    -- ours: whether it exists on our server yet (made at the first run, E6)
    created    boolean NOT NULL DEFAULT true,
    -- theirs: seen at the last discovery
    seen       boolean NOT NULL DEFAULT true
);
CREATE UNIQUE INDEX calendar_ours_url ON calendar (person, url) WHERE side = 'ours';
CREATE UNIQUE INDEX calendar_theirs_url ON calendar (connection, url) WHERE side = 'theirs';

CREATE TABLE pair (
    id         uuid PRIMARY KEY,
    person     uuid NOT NULL REFERENCES person (id),
    connection uuid NOT NULL REFERENCES connection (id),
    ours       uuid NOT NULL REFERENCES calendar (id),
    -- the calendar of theirs: an external id (system caldav, kind calendar, value the collection URL)
    theirs_system text NOT NULL,
    theirs_kind   text NOT NULL,
    theirs        text NOT NULL,
    theirs_name   text NOT NULL,
    direction  text NOT NULL CHECK (direction IN ('both', 'off')),
    origin     text NOT NULL CHECK (origin IN ('proposed', 'ticked', 'declared')),
    state      text NOT NULL CHECK (state IN ('proposed', 'live', 'stopped', 'held', 'off')),
    why        text,
    -- why a pair is held or stopped, shown to the person
    reason     text,
    -- the status file exists (a live pair whose file is missing is stopped, M5)
    has_base   boolean NOT NULL DEFAULT false,
    UNIQUE (connection, ours),
    UNIQUE (theirs)
);

-- The traffic (S6). Rows come from engine operations only. `seq` orders the rows and drives the replay of the
-- stream; a row that changes later (a failing item, a state row) keeps its id and gets a new `updated_at`.
CREATE TABLE activity (
    id         uuid PRIMARY KEY,
    seq        bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    at         timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    person     uuid NOT NULL REFERENCES person (id),
    connection uuid NOT NULL REFERENCES connection (id),
    pair       uuid REFERENCES pair (id),
    run        uuid,
    uid        text NOT NULL DEFAULT '',
    flow       text CHECK (flow IN ('in', 'out')),
    -- 'summary' (the counts of a run) and 'state' (a connection or pair changed) are for the page only
    op         text NOT NULL CHECK (op IN ('add', 'change', 'remove', 'conflict', 'error', 'summary', 'state')),
    title      text NOT NULL,
    -- the reason of a failure, or the text of the losing copy of a conflict
    detail     text NOT NULL DEFAULT '',
    ok         boolean NOT NULL DEFAULT true,
    from_name  text,
    to_name    text,
    -- the counts of a summary row: {"add":n,"change":n,"remove":n}
    counts     text,
    -- an item covered by a summary row: shown on demand only
    hidden     boolean NOT NULL DEFAULT false
);
CREATE INDEX activity_person_seq ON activity (person, seq);
CREATE INDEX activity_pair_uid ON activity (pair, uid, seq);

-- a repeated key acts once (the contract's rule for every changing call)
CREATE TABLE idempotency (
    op     text NOT NULL,
    key    text NOT NULL,
    input  text NOT NULL,
    output text NOT NULL,
    PRIMARY KEY (op, key)
);
