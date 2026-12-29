package cachefill

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

const (
	lockTTL    = 2 * time.Second
	lockWait   = 2 * time.Second
	lockPoll   = 15 * time.Millisecond
	lockPrefix = "fill:"
)

var unlockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
end
return 0
`)

type call struct {
	done chan struct{}
	err  error
}

type Group struct {
	mu sync.Mutex
	m  map[string]*call
}

func (g *Group) DoKeys(ctx context.Context, keys []string, load func(owned []string) error) error {
	if len(keys) == 0 {
		return nil
	}

	owned := make([]string, 0, len(keys))
	ownedCalls := make([]*call, 0, len(keys))
	waits := make([]*call, 0, len(keys))

	g.mu.Lock()
	if g.m == nil {
		g.m = make(map[string]*call)
	}
	seenWait := make(map[*call]struct{})
	for _, key := range keys {
		if c, ok := g.m[key]; ok {
			if _, dup := seenWait[c]; !dup {
				seenWait[c] = struct{}{}
				waits = append(waits, c)
			}
			continue
		}
		c := &call{done: make(chan struct{})}
		g.m[key] = c
		owned = append(owned, key)
		ownedCalls = append(ownedCalls, c)
	}
	g.mu.Unlock()

	var err error
	if len(owned) > 0 {
		err = load(owned)
		g.mu.Lock()
		for i, key := range owned {
			ownedCalls[i].err = err
			close(ownedCalls[i].done)
			delete(g.m, key)
		}
		g.mu.Unlock()
	}

	for _, c := range waits {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-c.done:
			if c.err != nil && err == nil {
				err = c.err
			}
		}
	}
	return err
}

func Fill(ctx context.Context, g *Group, rdb redis.UniversalClient, keys []string, ready func(context.Context, []string) ([]string, error), load func(context.Context, []string) error) error {
	return g.DoKeys(ctx, keys, func(owned []string) error {
		return fillLocked(ctx, rdb, owned, ready, load)
	})
}

func fillLocked(ctx context.Context, rdb redis.UniversalClient, keys []string, ready func(context.Context, []string) ([]string, error), load func(context.Context, []string) error) error {
	token, err := lockToken()
	if err != nil {
		return load(ctx, keys)
	}

	locked, pending := tryLocks(ctx, rdb, keys, token)
	defer unlockAll(ctx, rdb, locked, token)

	need := append([]string{}, locked...)
	if len(pending) > 0 {
		still, waitErr := waitReady(ctx, pending, ready)
		if waitErr != nil && !errors.Is(waitErr, context.Canceled) && !errors.Is(waitErr, context.DeadlineExceeded) {
			return waitErr
		}
		need = append(need, still...)
	}
	if len(need) == 0 {
		return nil
	}
	missing, err := ready(ctx, need)
	if err != nil {
		missing = need
	}
	if len(missing) == 0 {
		return nil
	}
	return load(ctx, missing)
}

func tryLocks(ctx context.Context, rdb redis.UniversalClient, keys []string, token string) (locked, pending []string) {
	pipe := rdb.Pipeline()
	cmds := make([]*redis.BoolCmd, len(keys))
	for i, key := range keys {
		cmds[i] = pipe.SetNX(ctx, lockPrefix+key, token, lockTTL)
	}
	_, _ = pipe.Exec(ctx)
	for i, cmd := range cmds {
		ok, err := cmd.Result()
		if err != nil || !ok {
			pending = append(pending, keys[i])
			continue
		}
		locked = append(locked, keys[i])
	}
	return locked, pending
}

func waitReady(ctx context.Context, keys []string, ready func(context.Context, []string) ([]string, error)) ([]string, error) {
	deadline := time.Now().Add(lockWait)
	pending := keys
	for len(pending) > 0 {
		missing, err := ready(ctx, pending)
		if err != nil {
			return pending, err
		}
		pending = missing
		if len(pending) == 0 {
			return nil, nil
		}
		if time.Now().After(deadline) {
			return pending, nil
		}
		timer := time.NewTimer(lockPoll)
		select {
		case <-ctx.Done():
			timer.Stop()
			return pending, ctx.Err()
		case <-timer.C:
		}
	}
	return nil, nil
}

func unlockAll(ctx context.Context, rdb redis.UniversalClient, keys []string, token string) {
	if len(keys) == 0 {
		return
	}
	ctx = context.WithoutCancel(ctx)
	for _, key := range keys {
		_ = unlockScript.Run(ctx, rdb, []string{lockPrefix + key}, token).Err()
	}
}

func lockToken() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(b[:]), nil
}

// Jitter spreads TTLs so keys filled together do not expire together.
func Jitter(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return ttl
	}
	span := ttl / 10
	if span <= 0 {
		return ttl
	}
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return ttl
	}
	n := int64(b[0])<<8 | int64(b[1])
	return ttl - time.Duration(n)%(span+1)
}
