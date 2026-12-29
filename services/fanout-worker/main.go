package main

import (
	"context"
	"net/http"
	"time"

	"github.com/luke-h1/chirp/pkg/app"
	"github.com/luke-h1/chirp/pkg/envx"
	"github.com/luke-h1/chirp/pkg/events"
	"github.com/luke-h1/chirp/pkg/feed"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/services/fanout-worker/internal/fanout"
)

func main() {
	app.Run(app.Options{Name: "fanout-worker", Redis: true}, func(_ context.Context, d app.Deps, _ *http.ServeMux) ([]app.Background, error) {
		var e envx.Env
		usersURL := e.Required("USERS_URL")
		capacity := e.Int("TIMELINE_CAP", feed.DefaultCap)
		cfg := fanout.Config{
			CelebrityThreshold: int64(e.Int("CELEBRITY_THRESHOLD", 10_000)),
			PageSize:           e.Int("FANOUT_PAGE_SIZE", 1000),
			Backfill:           e.Int("FOLLOW_BACKFILL", 50),
			UnfollowScan:       capacity,
		}
		name := e.String("CONSUMER_NAME", e.String("HOSTNAME", "fanout-local"))
		if err := e.Err(); err != nil {
			return nil, err
		}
		f := fanout.New(
			fanout.UsersClient{HTTP: httpx.NewClient(10 * time.Second), Base: usersURL},
			fanout.RedisTimelines{Redis: d.Redis, Cap: capacity},
			d.Log, cfg,
		)
		consumer := &events.Consumer{
			Redis: d.Redis, Group: "fanout", Name: name,
			Streams: []string{events.StreamTweets, events.StreamGraph},
			Handler: f.Handle, Log: d.Log,
		}
		return []app.Background{
			consumer.Run,
			func(ctx context.Context) error {
				return events.WatchLag(ctx, d.Redis, "fanout", consumer.Streams, d.Log)
			},
		}, nil
	})
}
