-- name: CreateCredential :exec
INSERT INTO auth.credentials (user_id, handle, password_hash)
VALUES ($1, $2, $3);

-- name: GetCredentialByHandle :one
SELECT user_id, handle, password_hash
FROM auth.credentials
WHERE lower(handle) = lower(@handle::text);

-- name: InsertRefreshToken :exec
INSERT INTO auth.refresh_tokens (id, family_id, user_id, token_hash, expires_at)
VALUES ($1, $2, $3, $4, $5);

-- name: LockRefreshToken :one
SELECT r.id, r.family_id, r.user_id, c.handle, r.expires_at, r.used_at, r.revoked_at
FROM auth.refresh_tokens r
JOIN auth.credentials c ON c.user_id = r.user_id
WHERE r.token_hash = $1
FOR UPDATE OF r;

-- name: MarkRefreshTokenUsed :exec
UPDATE auth.refresh_tokens SET used_at = $2 WHERE id = $1;

-- name: RevokeRefreshFamily :exec
UPDATE auth.refresh_tokens SET revoked_at = $2
WHERE family_id = $1 AND revoked_at IS NULL;
