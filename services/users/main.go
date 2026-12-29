package main

import (
	"context"
	"net/http"

	"github.com/luke-h1/chirp/pkg/app"
	"github.com/luke-h1/chirp/pkg/events"
	"github.com/luke-h1/chirp/services/users/internal/api"
	"github.com/luke-h1/chirp/services/users/migrations"
)

func main() {
	app.Run(app.Options{
		Name:          "users",
		Schema:        "users",
		Migrations:    migrations.FS,
		Redis:         true,
		TrustIdentity: true,
	}, func(_ context.Context, d app.Deps, mux *http.ServeMux) ([]app.Background, error) {
		api.New(d.Pool, d.ReadPool, d.Redis, d.Log).Register(mux)
		relay := &events.Relay{Pool: d.Pool, Redis: d.Redis, Schema: "users", Log: d.Log}
		return []app.Background{relay.Run}, nil
	})
}
