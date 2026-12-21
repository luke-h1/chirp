-- +goose Up
CREATE SCHEMA IF NOT EXISTS users;

CREATE TABLE users.profiles (
    id              bigint PRIMARY KEY,
    handle          text NOT NULL,
    display_name    text NOT NULL DEFAULT '',
    bio             text NOT NULL DEFAULT '',
    followers_count bigint NOT NULL DEFAULT 0,
    following_count bigint NOT NULL DEFAULT 0,
    created_at      timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX profiles_handle_key ON users.profiles (lower(handle));

CREATE TABLE users.follows (
    follower_id bigint NOT NULL REFERENCES users.profiles (id) ON DELETE CASCADE,
    followee_id bigint NOT NULL REFERENCES users.profiles (id) ON DELETE CASCADE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (follower_id, followee_id),
    CHECK (follower_id <> followee_id)
);

CREATE INDEX follows_followee_idx ON users.follows (followee_id, follower_id);

CREATE TABLE users.outbox (
    id         bigserial PRIMARY KEY,
    stream     text NOT NULL,
    type       text NOT NULL,
    payload    jsonb NOT NULL,
    request_id text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE users.outbox;
DROP TABLE users.follows;
DROP TABLE users.profiles;
