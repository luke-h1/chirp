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
	mux    *http.ServeMux
	limits Limits
}

func New(log *slog.Logger, keys *Keys, up Upstreams, limits Limits) *Gateway {
	g := &Gateway{keys: keys, log: log, mux: http.NewServeMux(), limits: limits}

	authProxy := g.limit(limits.AuthIP, ratelimit.ClientIP)(g.proxy(up.Auth, "/v1/auth"))
	for _, p := range []string{"signup", "login", "refresh", "logout"} {
		g.mux.Handle("POST /v1/auth/"+p, authProxy)
	}

	g.mux.Handle("GET /v1/me", g.authed(http.HandlerFunc(me)))

	for prefix, target := range map[string]*url.URL{
		"/v1/users/":    up.Users,
		"/v1/tweets":    up.Tweets,
		"/v1/tweets/":   up.Tweets,
		"/v1/timeline/": up.Timeline,
	} {
		if target != nil {
			g.mux.Handle(prefix, g.authed(g.proxy(target, "")))
		}
	}
	return g
}

func (g *Gateway) Register(mux *http.ServeMux) { mux.Handle("/v1/", g.mux) }

// Identity headers are always rebuilt from the JWT, never trusted from the client.
func (g *Gateway) proxy(target *url.URL, strip string) http.Handler {
	return &httputil.ReverseProxy{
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
