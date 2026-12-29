-- name: CreateProfile :exec
INSERT INTO users.profiles (id, handle) VALUES ($1, $2)
ON CONFLICT (id) DO NOTHING;

-- name: DeleteProfile :exec
DELETE FROM users.profiles WHERE id = $1;

-- name: GetProfile :one
SELECT * FROM users.profiles WHERE id = $1;

-- name: GetProfileByHandle :one
SELECT * FROM users.profiles WHERE lower(handle) = lower(@handle::text);

-- name: GetProfiles :many
SELECT * FROM users.profiles WHERE id = ANY(@ids::bigint[]);

-- name: UpdateProfile :one
UPDATE users.profiles
SET display_name = COALESCE(sqlc.narg(display_name), display_name),
    bio = COALESCE(sqlc.narg(bio), bio)
WHERE id = $1
RETURNING *;

-- name: InsertFollow :execrows
INSERT INTO users.follows (follower_id, followee_id) VALUES ($1, $2)
ON CONFLICT DO NOTHING;

-- name: DeleteFollow :execrows
DELETE FROM users.follows WHERE follower_id = $1 AND followee_id = $2;

-- name: AddFollowCounts :exec
UPDATE users.profiles
SET followers_count = followers_count + CASE WHEN id = @followee_id::bigint THEN @delta::bigint ELSE 0 END,
    following_count = following_count + CASE WHEN id = @follower_id::bigint THEN @delta::bigint ELSE 0 END
WHERE id IN (@follower_id::bigint, @followee_id::bigint);

-- name: ListFollowers :many
SELECT follower_id FROM users.follows
WHERE followee_id = $1 AND follower_id < @before::bigint
ORDER BY follower_id DESC
LIMIT $2;

-- name: ListFollowing :many
SELECT followee_id FROM users.follows
WHERE follower_id = $1 AND followee_id < @before::bigint
ORDER BY followee_id DESC
LIMIT $2;

-- name: ListFollowingWithMinFollowers :many
SELECT f.followee_id FROM users.follows f
JOIN users.profiles p ON p.id = f.followee_id
WHERE f.follower_id = $1 AND p.followers_count >= @min_followers::bigint;
