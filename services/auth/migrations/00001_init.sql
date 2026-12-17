-- +goose Up
CREATE SCHEMA IF NOT EXISTS auth;

CREATE TABLE auth.credentials (
    user_id       bigint PRIMARY KEY,
    handle        text NOT NULL,
    password_hash text NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX credentials_handle_key ON auth.credentials (lower(handle));

CREATE TABLE auth.refresh_tokens (
    id         bigint PRIMARY KEY,
    family_id  bigint NOT NULL,
    user_id    bigint NOT NULL REFERENCES auth.credentials (user_id) ON DELETE CASCADE,
    token_hash bytea NOT NULL UNIQUE,
    expires_at timestamptz NOT NULL,
    used_at    timestamptz,
    revoked_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX refresh_tokens_family_idx ON auth.refresh_tokens (family_id);

-- +goose Down
DROP TABLE auth.refresh_tokens;
DROP TABLE auth.credentials;
