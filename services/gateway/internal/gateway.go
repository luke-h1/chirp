package gateway

import (
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/requestid"
	"github.com/luke-h1/chirp/services/gateway/internal/ratelimit"
)

type Upstreams struct {
	Auth     *url.URL
	Users    *url.URL
	Tweets   *url.URL
	Timeline *url.URL
}

type Limits struct {
	Limiter *ratelimit.Limiter
	AuthIP  ratelimit.Rule
	User    ratelimit.Rule
	IP      ratelimit.Rule
}

type Gateway struct {
	keys   *Keys
	log    *slog.Logger
	limits Limits
	up     Upstreams
}

func New(log *slog.Logger, keys *Keys, up Upstreams, limits Limits) *Gateway {
	return &Gateway{keys: keys, log: log, limits: limits, up: up}
}

func (g *Gateway) Register(mux *http.ServeMux) {
	authProxy := g.limit(g.limits.AuthIP, ratelimit.ClientIP)(g.proxy(g.up.Auth, "/v1/auth"))
	for _, p := range []string{"signup", "login", "refresh", "logout"} {
		mux.Handle("POST /v1/auth/"+p, authProxy)
	}

	mux.Handle("GET /v1/me", g.authed(http.HandlerFunc(me)))

	if g.up.Users != nil {
		users := g.authed(g.proxy(g.up.Users, ""))
		for _, pattern := range []string{
			"GET /v1/users/{handle}",
			"PATCH /v1/users/me",
			"POST /v1/users/{id}/follow",
			"DELETE /v1/users/{id}/follow",
			"GET /v1/users/{id}/followers",
			"GET /v1/users/{id}/following",
		} {
			mux.Handle(pattern, users)
		}
	}

	if g.up.Tweets != nil {
		tweets := g.authed(g.proxy(g.up.Tweets, ""))
		for _, pattern := range []string{
			"POST /v1/tweets",
			"GET /v1/tweets/{id}",
			"DELETE /v1/tweets/{id}",
			"POST /v1/tweets/{id}/like",
			"DELETE /v1/tweets/{id}/like",
			"POST /v1/tweets/{id}/retweet",
			"DELETE /v1/tweets/{id}/retweet",
			"GET /v1/tweets/{id}/replies",
		} {
			mux.Handle(pattern, tweets)
		}
	}

	if g.up.Timeline != nil {
		timeline := g.authed(g.proxy(g.up.Timeline, ""))
		mux.Handle("GET /v1/timeline/home", timeline)
		mux.Handle("GET /v1/timeline/users/{id}", timeline)
	}
}

// Identity headers are always rebuilt from the JWT, never trusted from the client.
func (g *Gateway) proxy(target *url.URL, strip string) http.Handler {
	return &httputil.ReverseProxy{
		Transport: httpx.NewTransport(),
		Rewrite: func(r *httputil.ProxyRequest) {
			r.SetURL(target)
			if strip != "" {
				r.Out.URL.Path = "/v1" + strings.TrimPrefix(r.In.URL.Path, strip)
				r.Out.URL.RawPath = ""
			}
			r.Out.Header.Del(authjwt.HeaderUserID)
			r.Out.Header.Del(authjwt.HeaderHandle)
			if p, ok := authjwt.PrincipalFrom(r.In.Context()); ok {
				r.Out.Header.Set(authjwt.HeaderUserID, p.UserID.String())
				r.Out.Header.Set(authjwt.HeaderHandle, p.Handle)
			}
			r.Out.Header.Set(requestid.Header, requestid.From(r.In.Context()))
			r.SetXForwarded()
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			g.log.ErrorContext(r.Context(), "upstream error", "upstream", target.Host, "err", err)
			httpx.WriteError(w, http.StatusBadGateway, "upstream_unavailable", "upstream unavailable")
		},
	}
}

func (g *Gateway) authed(next http.Handler) http.Handler {
	return httpx.Chain(next,
		g.limit(g.limits.IP, ratelimit.ClientIP),
		g.requireUser,
		g.limit(g.limits.User, userKey),
	)
}

func (g *Gateway) limit(rule ratelimit.Rule, key ratelimit.KeyFunc) httpx.Middleware {
	if g.limits.Limiter == nil {
		return func(next http.Handler) http.Handler { return next }
	}
	return g.limits.Limiter.Middleware(rule, key)
}

func userKey(r *http.Request) (string, bool) {
	p, ok := authjwt.PrincipalFrom(r.Context())
	return p.UserID.String(), ok
}

func (g *Gateway) requireUser(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := g.keys.Verifier()
		if v == nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "not_ready", "auth key not loaded")
			return
		}
		raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || raw == "" {
			httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", "missing bearer token")
			return
		}
		p, err := v.Verify(raw)
		if err != nil {
			httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", "invalid or expired token")
			return
		}
		next.ServeHTTP(w, r.WithContext(authjwt.WithPrincipal(r.Context(), p)))
	})
}

func me(w http.ResponseWriter, r *http.Request) {
	p, _ := authjwt.PrincipalFrom(r.Context())
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"user_id": p.UserID, "handle": p.Handle})
}
