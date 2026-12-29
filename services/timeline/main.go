package main

import (
	"context"
	"net/http"
	"time"

	"github.com/luke-h1/chirp/pkg/app"
	"github.com/luke-h1/chirp/pkg/envx"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/services/timeline/internal/timeline"
)

func main() {
	app.Run(app.Options{Name: "timeline", Redis: true, TrustIdentity: true}, func(_ context.Context, d app.Deps, mux *http.ServeMux) ([]app.Background, error) {
		var e envx.Env

		cfg := timeline.Config{
			TweetsURL:          e.Required("TWEETS_URL"),
			UsersURL:           e.Required("USERS_URL"),
			CelebrityThreshold: int64(e.Int("CELEBRITY_THRESHOLD", 10_000)),
			CelebrityCacheTTL:  e.Duration("CELEBRITY_CACHE_TTL", time.Minute),
		}

		if err := e.Err(); err != nil {
			return nil, err
		}
		timeline.New(d.Redis, httpx.NewClient(5*time.Second), cfg, d.Log).Register(mux)
		return nil, nil
	})
}
