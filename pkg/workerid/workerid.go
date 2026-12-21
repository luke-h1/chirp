package workerid

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/luke-h1/chirp/pkg/requestid"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/redis/go-redis/v9"
)

var (
	ErrExhausted = errors.New("workerid: all worker ids are leased")
	ErrLost      = errors.New("workerid: lease lost")
)

var renewScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("PEXPIRE", KEYS[1], ARGV[2])
end
return 0`)

var releaseScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0`)

type Lease struct {
	ID    int64
	rdb   redis.UniversalClient
	key   string
	token string
	ttl   time.Duration
}

func Acquire(ctx context.Context, rdb redis.UniversalClient, ttl time.Duration) (*Lease, error) {
	token := requestid.New()
	start := rand.Int64N(snowflake.MaxWorkerID + 1)

	for i := range int64(snowflake.MaxWorkerID + 1) {
		id := (start + i) % (snowflake.MaxWorkerID + 1)
		key := fmt.Sprintf("snowflake:worker:%d", id)
		ok, err := rdb.SetNX(ctx, key, token, ttl).Result()
		if err != nil {
			return nil, fmt.Errorf("workerid: acquire: %w", err)
		}

		if ok {
			return &Lease{ID: id, rdb: rdb, key: key, token: token, ttl: ttl}, nil
		}
	}
	return nil, ErrExhausted
}

// `Keep` renews the lease until ctx ends. It returns ErrLost if another process could now hold the ID.
func (l *Lease) Keep(ctx context.Context) error {
	t := time.NewTicker(l.ttl / 3)
	defer t.Stop()
	deadline := time.Now().Add(l.ttl)

	for {
		select {
		case <-ctx.Done():
			return nil

		case <-t.C:
		}

		n, err := renewScript.Run(ctx, l.rdb, []string{l.key}, l.token, l.ttl.Milliseconds()).Int()

		switch {
		case err == nil && n == 1:
			deadline = time.Now().Add(l.ttl)

		case err == nil:
			return ErrLost

		case time.Now().After(deadline):
			return fmt.Errorf("%w: %w", ErrLost, err)
		}
	}
}

func (l *Lease) Release(ctx context.Context) error {
	return releaseScript.Run(ctx, l.rdb, []string{l.key}, l.token).Err()
}
