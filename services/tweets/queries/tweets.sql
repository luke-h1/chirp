-- name: InsertTweet :exec
INSERT INTO tweets.tweets (id, author_id, text, reply_to_id, retweet_of_id)
VALUES ($1, $2, $3, $4, $5);

-- name: GetTweet :one
SELECT * FROM tweets.tweets WHERE id = $1;

-- name: GetTweets :many
SELECT * FROM tweets.tweets WHERE id = ANY(@ids::bigint[]);

-- name: SoftDeleteTweet :one
UPDATE tweets.tweets SET deleted_at = now()
WHERE id = $1 AND author_id = $2 AND deleted_at IS NULL
RETURNING id, reply_to_id, retweet_of_id;

-- name: SoftDeleteRetweet :one
UPDATE tweets.tweets SET deleted_at = now()
WHERE author_id = $1 AND retweet_of_id = $2 AND deleted_at IS NULL
RETURNING id;

-- name: InsertLike :execrows
INSERT INTO tweets.likes (tweet_id, user_id) VALUES ($1, $2)
ON CONFLICT DO NOTHING;

-- name: DeleteLike :execrows
DELETE FROM tweets.likes WHERE tweet_id = $1 AND user_id = $2;

-- name: ListAuthorTweetIDs :many
SELECT id FROM tweets.tweets
WHERE author_id = $1 AND id < @before::bigint AND deleted_at IS NULL AND reply_to_id IS NULL
ORDER BY id DESC
LIMIT $2;

-- name: ListReplyIDs :many
SELECT id FROM tweets.tweets
WHERE reply_to_id = $1 AND id < @before::bigint AND deleted_at IS NULL
ORDER BY id DESC
LIMIT $2;

-- name: SetCounts :exec
UPDATE tweets.tweets AS t
SET like_count = u.likes, retweet_count = u.retweets, reply_count = u.replies
FROM (
    SELECT unnest(@ids::bigint[]) AS id, unnest(@likes::bigint[]) AS likes,
           unnest(@retweets::bigint[]) AS retweets, unnest(@replies::bigint[]) AS replies
) AS u
WHERE t.id = u.id;

-- name: RecountTweet :one
SELECT
    (SELECT count(*) FROM tweets.likes l WHERE l.tweet_id = @id::bigint)::bigint AS likes,
    (SELECT count(*) FROM tweets.tweets r WHERE r.retweet_of_id = @id::bigint AND r.deleted_at IS NULL)::bigint AS retweets,
    (SELECT count(*) FROM tweets.tweets r WHERE r.reply_to_id = @id::bigint AND r.deleted_at IS NULL)::bigint AS replies;
