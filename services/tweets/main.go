package main

import (
	"context"
	"net/http"
	"time"

	"github.com/luke-h1/chirp/pkg/app"
	"github.com/luke-h1/chirp/pkg/envx"
	"github.com/luke-h1/chirp/pkg/events"
	"github.com/luke-h1/chirp/pkg/feed"
	"github.com/luke-h1/chirp/services/tweets/internal/api"
	"github.com/luke-h1/chirp/services/tweets/internal/tweets"
	"github.com/luke-h1/chirp/services/tweets/migrations"
)

func main() {
	app.Run(app.Options{
		Name:          "tweets",
		Schema:        "tweets",
		Migrations:    migrations.FS,
		Redis:         true,
		SnowflakeIDs:  true,
		TrustIdentity: true,
	}, func(_ context.Context, deps app.Deps, mux *http.ServeMux) ([]app.Background, error) {
		var e envx.Env
		cfg := tweets.Config{
			BodyTTL:       e.Duration("TWEET_CACHE_TTL", time.Hour),
			CounterTTL:    e.Duration("COUNTER_TTL", 2*time.Hour),
			FlushInterval: e.Duration("COUNTER_FLUSH_INTERVAL", 2*time.Second),
			UserFeedCap:   e.Int("TIMELINE_CAP", feed.DefaultCap),
		}

		if err := e.Err(); err != nil {
			return nil, err
		}

		svc, err := tweets.New(deps.Pool, deps.ReadPool, deps.Redis, deps.IDs, deps.Log, cfg)
		if err != nil {
			return nil, err
		}

		api.New(svc, deps.Log).Register(mux)
		relay := &events.Relay{Pool: deps.Pool, Redis: deps.Redis, Schema: "tweets", Log: deps.Log}
		return []app.Background{
			relay.Run,
			svc.RunFlusher,
		}, nil
	})
}
