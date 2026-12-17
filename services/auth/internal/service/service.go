package service

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/luke-h1/chirp/services/auth/internal/password"
)

var (
	ErrNotFound           = errors.New("not found")
	ErrHandleTaken        = errors.New("handle is taken")
	ErrInvalidCredentials = errors.New("invalid handle or password")
	ErrInvalidRefresh     = errors.New("invalid refresh token")
	ErrRefreshReused      = errors.New("refresh token reused, session revoked")
)

type ValidationError struct{ Msg string }

func (e ValidationError) Error() string { return e.Msg }

type Credential struct {
	UserID       snowflake.ID
	Handle       string
	PasswordHash string
}

type RefreshToken struct {
	ID        snowflake.ID
	FamilyID  snowflake.ID
	UserID    snowflake.ID
	Handle    string
	Hash      []byte
	ExpiresAt time.Time
	UsedAt    *time.Time
	RevokedAt *time.Time
}

type Store interface {
	CredentialByHandle(ctx context.Context, handle string) (Credential, error)
	// WithTx commits when fn returns nil, so fn must return nil for writes that must persist.
	WithTx(ctx context.Context, fn func(Tx) error) error
}

type Tx interface {
	CreateCredential(ctx context.Context, c Credential) error
	InsertRefreshToken(ctx context.Context, t RefreshToken) error
	LockRefreshToken(ctx context.Context, hash []byte) (RefreshToken, error)
	MarkRefreshTokenUsed(ctx context.Context, id snowflake.ID, at time.Time) error
	RevokeFamily(ctx context.Context, familyID snowflake.ID, at time.Time) error
}

// Create must be idempotent: a signup retry calls it again.
type Profiles interface {
	Create(ctx context.Context, id snowflake.ID, handle string) error
}

type IDGenerator interface {
	Next() (snowflake.ID, error)
}

type Tokens struct {
	UserID           snowflake.ID `json:"user_id"`
	Handle           string       `json:"handle"`
	AccessToken      string       `json:"access_token"`
	AccessExpiresAt  time.Time    `json:"access_expires_at"`
	RefreshToken     string       `json:"refresh_token"`
	RefreshExpiresAt time.Time    `json:"refresh_expires_at"`
}

type Config struct {
	RefreshTTL     time.Duration
	PasswordParams password.Params
}

type Service struct {
	store    Store
	ids      IDGenerator
	profiles Profiles
	signer   *authjwt.Signer
	cfg      Config
	now      func() time.Time
	dummy    string
}

func New(store Store, ids IDGenerator, signer *authjwt.Signer, profiles Profiles, cfg Config) (*Service, error) {
	dummy, err := password.Hash("timing-equaliser", cfg.PasswordParams)
	if err != nil {
		return nil, err
	}
	return &Service{store: store, ids: ids, profiles: profiles, signer: signer, cfg: cfg, now: time.Now, dummy: dummy}, nil
}

var handleRe = regexp.MustCompile(`^[A-Za-z0-9_]{3,15}$`)

const (
	minPasswordLen = 8
	maxPasswordLen = 128
)

func (s *Service) Signup(ctx context.Context, handle, pw string) (Tokens, error) {
	if !handleRe.MatchString(handle) {
		return Tokens{}, ValidationError{"handle must be 3 to 15 letters, digits or underscores"}
	}
	if len(pw) < minPasswordLen || len(pw) > maxPasswordLen {
		return Tokens{}, ValidationError{fmt.Sprintf("password must be %d to %d bytes", minPasswordLen, maxPasswordLen)}
	}
	hash, err := password.Hash(pw, s.cfg.PasswordParams)
	if err != nil {
		return Tokens{}, err
	}
	userID, err := s.ids.Next()
	if err != nil {
		return Tokens{}, err
	}
	var out Tokens
	err = s.store.WithTx(ctx, func(tx Tx) error {
		if err := tx.CreateCredential(ctx, Credential{UserID: userID, Handle: handle, PasswordHash: hash}); err != nil {
			return err
		}
		// Inside the transaction: if users fails, the credential rolls back and the client can retry.
		if err := s.profiles.Create(ctx, userID, handle); err != nil {
			return fmt.Errorf("create profile: %w", err)
		}
		familyID, err := s.ids.Next()
		if err != nil {
			return err
		}
		out, err = s.issue(ctx, tx, userID, handle, familyID)
		return err
	})
	return out, err
}

func (s *Service) Login(ctx context.Context, handle, pw string) (Tokens, error) {
	if len(pw) > maxPasswordLen {
		return Tokens{}, ErrInvalidCredentials
	}
	cred, err := s.store.CredentialByHandle(ctx, handle)
	if errors.Is(err, ErrNotFound) {
		// Hash anyway so an unknown handle takes as long as a wrong password.
		_, _ = password.Verify(pw, s.dummy)
		return Tokens{}, ErrInvalidCredentials
	}
	if err != nil {
		return Tokens{}, err
	}
	ok, err := password.Verify(pw, cred.PasswordHash)
	if err != nil {
		return Tokens{}, err
	}
	if !ok {
		return Tokens{}, ErrInvalidCredentials
	}
	familyID, err := s.ids.Next()
	if err != nil {
		return Tokens{}, err
	}
	var out Tokens
	err = s.store.WithTx(ctx, func(tx Tx) error {
		out, err = s.issue(ctx, tx, cred.UserID, cred.Handle, familyID)
		return err
	})
	return out, err
}

// A second use of the same refresh token revokes its whole family.
func (s *Service) Refresh(ctx context.Context, raw string) (Tokens, error) {
	var (
		out    Tokens
		reused bool
	)
	err := s.store.WithTx(ctx, func(tx Tx) error {
		rt, err := tx.LockRefreshToken(ctx, hashToken(raw))
		if errors.Is(err, ErrNotFound) {
			return ErrInvalidRefresh
		}
		if err != nil {
			return err
		}
		now := s.now()
		switch {
		case rt.RevokedAt != nil:
			return ErrInvalidRefresh
		case rt.UsedAt != nil:
			reused = true
			return tx.RevokeFamily(ctx, rt.FamilyID, now)
		case !now.Before(rt.ExpiresAt):
			return ErrInvalidRefresh
		}
		if err := tx.MarkRefreshTokenUsed(ctx, rt.ID, now); err != nil {
			return err
		}
		out, err = s.issue(ctx, tx, rt.UserID, rt.Handle, rt.FamilyID)
		return err
	})
	if err != nil {
		return Tokens{}, err
	}
	if reused {
		return Tokens{}, ErrRefreshReused
	}
	return out, nil
}

func (s *Service) Logout(ctx context.Context, raw string) error {
	return s.store.WithTx(ctx, func(tx Tx) error {
		rt, err := tx.LockRefreshToken(ctx, hashToken(raw))
		if errors.Is(err, ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		return tx.RevokeFamily(ctx, rt.FamilyID, s.now())
	})
}

func (s *Service) issue(ctx context.Context, tx Tx, userID snowflake.ID, handle string, familyID snowflake.ID) (Tokens, error) {
	id, err := s.ids.Next()
	if err != nil {
		return Tokens{}, err
	}
	raw, err := newRefreshToken()
	if err != nil {
		return Tokens{}, err
	}
	refreshExp := s.now().Add(s.cfg.RefreshTTL)
	if err := tx.InsertRefreshToken(ctx, RefreshToken{
		ID: id, FamilyID: familyID, UserID: userID, Hash: hashToken(raw), ExpiresAt: refreshExp,
	}); err != nil {
		return Tokens{}, err
	}
	access, accessExp, err := s.signer.Sign(userID, handle)
	if err != nil {
		return Tokens{}, err
	}
	return Tokens{
		UserID: userID, Handle: handle,
		AccessToken: access, AccessExpiresAt: accessExp,
		RefreshToken: raw, RefreshExpiresAt: refreshExp,
	}, nil
}

func newRefreshToken() (string, error) {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

func hashToken(raw string) []byte {
	sum := sha256.Sum256([]byte(raw))
	return sum[:]
}
