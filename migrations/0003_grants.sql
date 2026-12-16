-- The person's own sign-in with the identity provider, kept so that the timer can reach THEIR calendars on our server
-- without them: the refresh token, sealed (AES-256-GCM, the key is a secret file of the deployment, the person's id is the
-- associated data), never in clear. `state` is `signin` once the provider refused the refresh: nothing else is deleted,
-- the page asks the person to sign in again, and a new sign-in replaces the row.

CREATE TABLE oidc_grant (
    person     uuid PRIMARY KEY REFERENCES person (id) ON DELETE CASCADE,
    refresh    bytea NOT NULL,
    -- the mailbox the provider named at the last sign-in (informational)
    account    text,
    state      text NOT NULL DEFAULT 'ok' CHECK (state IN ('ok', 'signin')),
    -- why the sign-in is gone (never a token)
    reason     text,
    updated_at timestamptz NOT NULL DEFAULT now()
);
