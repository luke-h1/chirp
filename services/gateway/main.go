package main

import (
	"context"
	"net/http"
	"net/url"
	"time"

	"github.com/luke-h1/chirp/pkg/app"
	"github.com/luke-h1/chirp/pkg/envx"
	"github.com/luke-h1/chirp/pkg/httpx"
	gateway "github.com/luke-h1/chirp/services/gateway/internal"
	"github.com/luke-h1/chirp/services/gateway/internal/ratelimit"
)

func main() {
	app.Run(app.Options{Name: "gateway", Redis: true}, func(_ context.Context, deps app.Deps, mux *http.ServeMux) ([]app.Background, error) {
		var e envx.Env

		raw := map[string]string{
			"auth":     e.Required("AUTH_URL"),
			"users":    e.Required("USERS_URL"),
			"tweets":   e.Required("TWEETS_URL"),
			"timeline": e.Required("TIMELINE_URL"),
		}

		limits := gateway.Limits{
			AuthIP: rule(&e, "auth_ip", "RATE_AUTH_IP", 5, 20),
			User:   rule(&e, "user", "RATE_USER", 20, 40),
			AuthIP: rule(&e, "auth_ip", "RATE_AUTH_IP", 5, 20),
		}

		if e.Bool("RATE_LIMIT_ENABLED", true) {
			limits.Limiter = ratelimit.New(deps.Redis, deps.Log)
		}

		if err := e.Err(); err != nil {
			return nil, err
		}

		parsed := map[string]*url.URL{}

		for name, v := range raw {
			u, err := url.Parse(v)
			if err != nil {
				return nil, err
			}
			parsed[name] = u
		}

		up := gateway.Upstreams{Auth: parsed["auth"], Users: parsed["users"], Tweets: parsed["tweets"], Timeline: parsed["timeline"]}

		keys := &gateway.Keys{}
		deps.Ready(keys.Ready)
		gateway.New(deps.Log, keys, up, limits).Register(mux)

		load := func(ctx context.Context) error {
			return keys.Load(ctx, deps.Log, httpx.NewClient(5*time.Second), raw["auth"])
		}
		return []app.Background{load}, nil
	})
}

func rule(e *envx.Env, name, prefix string, rate, burst int) ratelimit.Rule {
	return ratelimit.Rule{
		Name:  name,
		Rate:  float64(e.Int(prefix+"_PER_SEC", rate)),
		Burst: e.Int(prefix+"_BURST", burst),
	}
}
