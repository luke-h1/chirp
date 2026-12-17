package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/luke-h1/chirp/services/auth/internal/db"
	"github.com/luke-h1/chirp/services/auth/internal/service"
)

const uniqueViolation = "23505"

type Store struct {
	pool *pgxpool.Pool
	q    *db.Queries
}

func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, q: db.New(pool)}
}

func (s *Store) CredentialByHandle(ctx context.Context, handle string) (service.Credential, error) {
	row, err := s.q.GetCredentialByHandle(ctx, handle)
	if errors.Is(err, pgx.ErrNoRows) {
		return service.Credential{}, service.ErrNotFound
	}
	if err != nil {
		return service.Credential{}, err
	}
	return service.Credential{UserID: snowflake.ID(row.UserID), Handle: row.Handle, PasswordHash: row.PasswordHash}, nil
}

func (s *Store) WithTx(ctx context.Context, fn func(service.Tx) error) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return fn(txStore{q: s.q.WithTx(tx)})
	})
}

type txStore struct{ q *db.Queries }

func (t txStore) CreateCredential(ctx context.Context, c service.Credential) error {
	err := t.q.CreateCredential(ctx, db.CreateCredentialParams{
		UserID: int64(c.UserID), Handle: c.Handle, PasswordHash: c.PasswordHash,
	})
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == uniqueViolation {
		return service.ErrHandleTaken
	}
	return err
}

func (t txStore) InsertRefreshToken(ctx context.Context, r service.RefreshToken) error {
	return t.q.InsertRefreshToken(ctx, db.InsertRefreshTokenParams{
		ID: int64(r.ID), FamilyID: int64(r.FamilyID), UserID: int64(r.UserID), TokenHash: r.Hash, ExpiresAt: r.ExpiresAt,
	})
}

func (t txStore) LockRefreshToken(ctx context.Context, hash []byte) (service.RefreshToken, error) {
	row, err := t.q.LockRefreshToken(ctx, hash)
	if errors.Is(err, pgx.ErrNoRows) {
		return service.RefreshToken{}, service.ErrNotFound
	}
	if err != nil {
		return service.RefreshToken{}, fmt.Errorf("lock refresh token: %w", err)
	}
	return service.RefreshToken{
		ID: snowflake.ID(row.ID), FamilyID: snowflake.ID(row.FamilyID), UserID: snowflake.ID(row.UserID),
		Handle: row.Handle, Hash: hash, ExpiresAt: row.ExpiresAt, UsedAt: row.UsedAt, RevokedAt: row.RevokedAt,
	}, nil
}

func (t txStore) MarkRefreshTokenUsed(ctx context.Context, id snowflake.ID, at time.Time) error {
	return t.q.MarkRefreshTokenUsed(ctx, db.MarkRefreshTokenUsedParams{ID: int64(id), UsedAt: &at})
}

func (t txStore) RevokeFamily(ctx context.Context, familyID snowflake.ID, at time.Time) error {
	return t.q.RevokeRefreshFamily(ctx, db.RevokeRefreshFamilyParams{FamilyID: int64(familyID), RevokedAt: &at})
}
