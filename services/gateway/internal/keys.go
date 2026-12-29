package gateway

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/luke-h1/chirp/pkg/authjwt"
)

type Keys struct {
	v atomic.Pointer[authjwt.Verifier]
}

func (k *Keys) Verifier() *authjwt.Verifier { return k.v.Load() }

func (k *Keys) Ready(context.Context) error {
	if k.v.Load() == nil {
		return fmt.Errorf("auth public key not loaded")
	}
	return nil
}

func (k *Keys) Load(ctx context.Context, log *slog.Logger, client *http.Client, authURL string) error {
	backoff := 250 * time.Millisecond

	for {
		pub, err := fetchKey(ctx, client, authURL)
		if err == nil {
			k.v.Store(authjwt.NewVerifier(pub))
			log.InfoContext(ctx, "auth public key loaded")
			return nil
		}
		log.WarnContext(ctx, "fetch auth public key failed, retrying", "err", err, "backoff", backoff.String())

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
		}
		backoff = min(backoff*2, 5*time.Second)
	}
}

func fetchKey(ctx context.Context, client *http.Client, authURL string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, authURL+"/v1/keys", nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}

	defer resp.Body.Close() //nolint:errcheck // read-only body

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status %d", resp.StatusCode)
	}

	var body struct {
		Alg       string `json:"alg"`
		PublicKey string `json:"public_key"`
	}

	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, err
	}

	if body.Alg != "EdDSA" {
		return nil, fmt.Errorf("unexpected alg %q", body.Alg)
	}

	return authjwt.ParsePublicKey(body.PublicKey)
}
