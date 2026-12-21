package ratelimit

import (
	"context"
	"log/slog"
	"math"
	"net"
	"net/http"
	"strconv"
	"time"

	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/redis/go-redis/v9"
)

var bucketScript = redis.NewScript(`
local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local t = redis.call("TIME")
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local b = redis.call("HMGET", KEYS[1], "tokens", "ts")
local tokens = tonumber(b[1]) or burst
local ts = tonumber(b[2]) or now
tokens = math.min(burst, tokens + math.max(0, now - ts) * rate / 1000)
local allowed, retry = 0, 0
if tokens >= 1 then
  tokens = tokens - 1
  allowed = 1
else
  retry = math.ceil((1 - tokens) * 1000 / rate)
end
redis.call("HSET", KEYS[1], "tokens", tokens, "ts", now)
redis.call("PEXPIRE", KEYS[1], math.ceil(burst * 1000 / rate) + 1000)
return {allowed, retry, math.floor(tokens)}`)

type Rule struct {
	Name  string
	Rate  float64
	Burst int
}

type Decision struct {
	Allowed    bool
	RetryAfter time.Duration
	Remaining  int64
}

type Limiter struct {
	rdb redis.Cmdable
	log *slog.Logger
}

func New(rdb redis.Cmdable, log *slog.Logger) *Limiter { return &Limiter{rdb: rdb, log: log} }

func (l *Limiter) Allow(ctx context.Context, rule Rule, key string) (Decision, error) {
	res, err := bucketScript.Run(ctx, l.rdb, []string{"rl:" + rule.Name + ":" + key}, rule.Rate, rule.Burst).Int64Slice()
	if err != nil {
		return Decision{}, err
	}
	return Decision{Allowed: res[0] == 1, RetryAfter: time.Duration(res[1]) * time.Millisecond, Remaining: res[2]}, nil
}

type KeyFunc func(*http.Request) (string, bool)

func (l *Limiter) Middleware(rule Rule, key KeyFunc) httpx.Middleware {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			k, ok := key(r)
			if !ok {
				next.ServeHTTP(w, r)
				return
			}
			d, err := l.Allow(r.Context(), rule, k)
			if err != nil {
				l.log.WarnContext(r.Context(), "rate limiter unavailable, allowing request", "rule", rule.Name, "err", err)
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("X-RateLimit-Remaining", strconv.FormatInt(d.Remaining, 10))
			if !d.Allowed {
				w.Header().Set("Retry-After", strconv.Itoa(int(math.Ceil(d.RetryAfter.Seconds()))))
				httpx.WriteError(w, http.StatusTooManyRequests, "rate_limited", "too many requests")
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func ClientIP(r *http.Request) (string, bool) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr, r.RemoteAddr != ""
	}
	return host, true
}
