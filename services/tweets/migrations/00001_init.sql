-- +goose Up
CREATE SCHEMA IF NOT EXISTS tweets;

CREATE TABLE tweets.tweets (
    id            bigint PRIMARY KEY,
    author_id     bigint NOT NULL,
    text          text NOT NULL,
    reply_to_id   bigint REFERENCES tweets.tweets (id),
    retweet_of_id bigint REFERENCES tweets.tweets (id),
    like_count    bigint NOT NULL DEFAULT 0,
    retweet_count bigint NOT NULL DEFAULT 0,
    reply_count   bigint NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    deleted_at    timestamptz
);

CREATE INDEX tweets_author_idx ON tweets.tweets (author_id, id DESC)
    WHERE deleted_at IS NULL AND reply_to_id IS NULL;
CREATE INDEX tweets_reply_idx ON tweets.tweets (reply_to_id, id DESC)
    WHERE reply_to_id IS NOT NULL AND deleted_at IS NULL;
CREATE UNIQUE INDEX tweets_one_retweet_key ON tweets.tweets (author_id, retweet_of_id)
    WHERE retweet_of_id IS NOT NULL AND deleted_at IS NULL;

CREATE TABLE tweets.likes (
    tweet_id   bigint NOT NULL REFERENCES tweets.tweets (id),
    user_id    bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tweet_id, user_id)
);

CREATE TABLE tweets.outbox (
    id         bigserial PRIMARY KEY,
    stream     text NOT NULL,
    type       text NOT NULL,
    payload    jsonb NOT NULL,
    request_id text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE tweets.outbox;
DROP TABLE tweets.likes;
DROP TABLE tweets.tweets;
