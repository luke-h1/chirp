package main

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"time"

	"github.com/luke-h1/chirp/pkg/app"
	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/envx"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/services/auth/internal/api"
	"github.com/luke-h1/chirp/services/auth/internal/password"
	"github.com/luke-h1/chirp/services/auth/internal/profiles"
	"github.com/luke-h1/chirp/services/auth/internal/service"
	"github.com/luke-h1/chirp/services/auth/internal/store"
	"github.com/luke-h1/chirp/services/auth/migrations"
)

func main() {
	if len(os.Args) > 1 && os.Args[1] == "genKey" {
		key, err := authjwt.GenerateKey()
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		fmt.Println(key)
		return
	}

	app.Run(app.Options{
		Name:         "auth",
		Schema:       "auth",
		Migrations:   migrations.FS,
		Redis:        true,
		SnowflakeIDs: true,
	}, func(_ context.Context, d app.Deps, mux *http.ServeMux) ([]app.Background, error) {
		var e envx.Env
		signingKey := e.Required("AUTH_SIGNING_KEY")
		usersURL := e.Required("USERS_URL")
		accessTTL := e.Duration("ACCESS_TOKEN_TTL", 15*time.Minute)
		refreshTTL := e.Duration("REFRESH_TOKEN_TTL", 30*24*time.Hour)

		if err := e.Err(); err != nil {
			return nil, err
		}

		key, err := authjwt.ParsePrivateKey(signingKey)
		if err != nil {
			return nil, err
		}

		signer := authjwt.NewSigner(key, accessTTL)
		svc, err := service.New(store.New(d.Pool), d.IDs, signer,
			profiles.New(httpx.NewClient(5*time.Second), usersURL),
			service.Config{RefreshTTL: refreshTTL, PasswordParams: password.Default})

		if err != nil {
			return nil, err
		}
		api.New(svc, signer, d.Log).Register(mux)
		return nil, nil
	})
}
