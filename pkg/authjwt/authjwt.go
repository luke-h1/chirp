package authjwt

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/luke-h1/chirp/pkg/snowflake"
)

const (
	Issuer       = "chirp-auth"
	Audience     = "chirp"
	HeaderUserID = "X-User-ID"
	HeaderHandle = "X-User-Handle"
)

var ErrInvalidToken = errors.New("invalid access token")

type Claims struct {
	Handle string `json:"handle"`
	jwt.RegisteredClaims
}

type Principal struct {
	UserID snowflake.ID
	Handle string
}

type Signer struct {
	key ed25519.PrivateKey
	ttl time.Duration
	now func() time.Time
}

func NewSigner(key ed25519.PrivateKey, ttl time.Duration) *Signer {
	return &Signer{key: key, ttl: ttl, now: time.Now}
}

func (s *Signer) PublicKey() ed25519.PublicKey {
	pub, _ := s.key.Public().(ed25519.PublicKey)
	return pub
}

func (s *Signer) Sign(userID snowflake.ID, handle string) (string, time.Time, error) {
	now := s.now()
	exp := now.Add(s.ttl)
	claims := Claims{
		Handle: handle,
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    Issuer,
			Subject:   userID.String(),
			Audience:  jwt.ClaimStrings{Audience},
			IssuedAt:  jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(exp),
		},
	}

	token, err := jwt.NewWithClaims(jwt.SigningMethodEdDSA, claims).SignedString(s.key)
	return token, exp, err
}

type Verifier struct {
	key    ed25519.PublicKey
	parser *jwt.Parser
}

func NewVerifier(key ed25519.PublicKey) *Verifier {
	return &Verifier{
		key: key,
		parser: jwt.NewParser(
			jwt.WithValidMethods([]string{jwt.SigningMethodEdDSA.Alg()}),
			jwt.WithIssuer(Issuer),
			jwt.WithAudience(Audience),
			jwt.WithExpirationRequired(),
			jwt.WithLeeway(5*time.Second),
		),
	}
}

func (v *Verifier) Verify(raw string) (Principal, error) {
	var claims Claims
	if _, err := v.parser.ParseWithClaims(raw, &claims, func(*jwt.Token) (any, error) { return v.key, nil }); err != nil {
		return Principal{}, fmt.Errorf("%w: %w", ErrInvalidToken, err)
	}
	id, err := snowflake.Parse(claims.Subject)
	if err != nil {
		return Principal{}, fmt.Errorf("%w: bad subject", ErrInvalidToken)
	}
	return Principal{UserID: id, Handle: claims.Handle}, nil
}

func GenerateKey() (string, error) {
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(priv.Seed()), nil
}

func ParsePrivateKey(b64Seed string) (ed25519.PrivateKey, error) {
	seed, err := base64.StdEncoding.DecodeString(b64Seed)
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, fmt.Errorf("signing key must be a base64 %d-byte Ed25519 seed", ed25519.SeedSize)
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

func EncodePublicKey(k ed25519.PublicKey) string { return base64.StdEncoding.EncodeToString(k) }

func ParsePublicKey(b64 string) (ed25519.PublicKey, error) {
	b, err := base64.StdEncoding.DecodeString(b64)
	if err != nil || len(b) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("public key must be base64 %d bytes", ed25519.PublicKeySize)
	}
	return ed25519.PublicKey(b), nil
}

type ctxKey struct{}

func WithPrincipal(ctx context.Context, p Principal) context.Context {
	return context.WithValue(ctx, ctxKey{}, p)
}

func PrincipalFrom(ctx context.Context) (Principal, bool) {
	p, ok := ctx.Value(ctxKey{}).(Principal)
	return p, ok
}

func TrustGatewayHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inner := r
		if raw := r.Header.Get(HeaderUserID); raw != "" {
			if id, err := snowflake.Parse(raw); err == nil {
				inner = r.WithContext(WithPrincipal(r.Context(), Principal{UserID: id, Handle: r.Header.Get(HeaderHandle)}))
			}
		}
		next.ServeHTTP(w, inner)
		// ServeMux writes Pattern on the request it received. Copy it back so
		// outer middleware can label metrics with the route, not the raw path.
		r.Pattern = inner.Pattern
	})
}
