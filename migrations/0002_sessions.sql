-- Sessions and open previews live in the record, so a restart of the service signs nobody out and loses no
-- preview (a replica that restarts, a rollout). One replica writes; nothing here is a secret: a session is the
-- hash of its cookie value, never the value.

CREATE TABLE session (
    token_hash text PRIMARY KEY,
    person     uuid NOT NULL REFERENCES person (id) ON DELETE CASCADE,
    name       text NOT NULL,
    expires_at timestamptz NOT NULL
);
CREATE INDEX session_expires ON session (expires_at);

-- An open preview: what the person was shown and has not yet executed. `plans` is the engine's plan as JSON.
CREATE TABLE preview (
    id         uuid PRIMARY KEY,
    person     uuid NOT NULL REFERENCES person (id) ON DELETE CASCADE,
    connection uuid NOT NULL REFERENCES connection (id) ON DELETE CASCADE,
    intent     text NOT NULL CHECK (intent IN ('confirm', 'resume', 'review')),
    first_run  boolean NOT NULL,
    expires_at timestamptz NOT NULL,
    plans      text NOT NULL
);
CREATE INDEX preview_connection ON preview (connection, intent);
