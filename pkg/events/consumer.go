package events

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/luke-h1/chirp/pkg/metrics"
	"github.com/luke-h1/chirp/pkg/requestid"
	"github.com/redis/go-redis/v9"
	"golang.org/x/sync/errgroup"
)

type Message struct {
	ID      string
	Stream  string
	Type    string
	Payload json.RawMessage
}

func (m Message) Decode(v any) error { return json.Unmarshal(m.Payload, v) }

type Handler func(ctx context.Context, m Message) error

type Consumer struct {
	Redis     redis.UniversalClient
	Group     string
	Name      string
	Streams   []string
	Handler   Handler
	Log       *slog.Logger
	Count     int64
	Block     time.Duration
	ClaimIdle time.Duration
}

func (c *Consumer) Run(ctx context.Context) error {
	count, block, claimIdle := c.Count, c.Block, c.ClaimIdle

	if count == 0 {
		count = 64
	}

	if block == 0 {
		block = 2 * time.Second
	}

	if claimIdle == 0 {
		claimIdle = 30 * time.Second
	}

	for _, s := range c.Streams {
		err := c.Redis.XGroupCreateMkStream(ctx, s, c.Group, "0").Err()
		if err != nil && !strings.HasPrefix(err.Error(), "BUSYGROUP") {
			return err
		}
	}

	// One XREADGROUP per stream: Redis Cluster rejects multi-key reads across slots.
	g, gctx := errgroup.WithContext(ctx)
	for _, stream := range c.Streams {
		g.Go(func() error {
			c.runStream(gctx, stream, count, block, claimIdle)
			return nil
		})
	}
	err := g.Wait()
	c.leave(context.WithoutCancel(ctx))
	return err
}

func (c *Consumer) runStream(ctx context.Context, stream string, count int64, block, claimIdle time.Duration) {
	lastClaim := time.Now()
	for ctx.Err() == nil {
		if time.Since(lastClaim) > claimIdle/2 {
			c.claimStream(ctx, stream, claimIdle, count)
			lastClaim = time.Now()
		}

		res, err := c.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.Group,
			Consumer: c.Name,
			Streams:  []string{stream, ">"},
			Count:    count,
			Block:    block,
		}).Result()

		if errors.Is(err, redis.Nil) {
			continue
		}

		if err != nil {
			if ctx.Err() != nil {
				break
			}
			c.Log.ErrorContext(ctx, "xreadgroup failed", "stream", stream, "err", err)
			time.Sleep(time.Second)
			continue
		}
		for _, s := range res {
			for _, m := range s.Messages {
				c.handle(ctx, s.Stream, m)
			}
		}
	}
}

func (c *Consumer) leave(ctx context.Context) {
	for _, s := range c.Streams {
		pending, err := c.Redis.XPendingExt(ctx, &redis.XPendingExtArgs{
			Stream:   s,
			Group:    c.Group,
			Consumer: c.Name,
			Start:    "-",
			End:      "+",
			Count:    1,
		}).Result()

		if err != nil || len(pending) > 0 {
			continue
		}

		if err := c.Redis.XGroupDelConsumer(ctx, s, c.Group, c.Name).Err(); err != nil {
			c.Log.WarnContext(ctx, "could not leave consumer group", "stream", s, "err", err)
		}
	}
}

func (c *Consumer) claimStream(ctx context.Context, stream string, idle time.Duration, count int64) {
	msgs, _, err := c.Redis.XAutoClaim(ctx, &redis.XAutoClaimArgs{
		Stream:   stream,
		Group:    c.Group,
		Consumer: c.Name,
		MinIdle:  idle,
		Start:    "0-0",
		Count:    count,
	}).Result()

	if err != nil {
		c.Log.ErrorContext(ctx, "xautoclaimfailed", "stream", stream, "err", err)
		return
	}

	for _, m := range msgs {
		c.handle(ctx, stream, m)
	}
}

func (c *Consumer) handle(ctx context.Context, stream string, raw redis.XMessage) {
	typ, _ := raw.Values["type"].(string)
	payload, _ := raw.Values["payload"].(string)
	rid, _ := raw.Values["request_id"].(string)
	if rid != "" {
		ctx = requestid.With(ctx, rid)
	}

	m := Message{ID: raw.ID, Stream: stream, Type: typ, Payload: json.RawMessage(payload)}
	if err := c.Handler(ctx, m); err != nil {
		metrics.Fanout.WithLabelValues(stream, typ, "error").Inc()
		c.Log.ErrorContext(ctx, "event handler failed, will retry", "stream", stream, "id", raw.ID, "type", typ, "err", err)
		return
	}
	if err := c.Redis.XAck(ctx, stream, c.Group, raw.ID).Err(); err != nil {
		c.Log.ErrorContext(ctx, "xack failed", "stream", stream, "id", raw.ID, "err", err)
		return
	}
	metrics.Fanout.WithLabelValues(stream, typ, "ok").Inc()
}

func WatchLag(ctx context.Context, rdb redis.UniversalClient, group string, streams []string, log *slog.Logger) error {
	tick := time.NewTicker(5 * time.Second)
	defer tick.Stop()
	for {
		for _, stream := range streams {
			groups, err := rdb.XInfoGroups(ctx, stream).Result()
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				log.WarnContext(ctx, "stream lag scrape failed", "stream", stream, "err", err)
				continue
			}
			for _, g := range groups {
				if g.Name != group {
					continue
				}
				lag := float64(g.Lag)
				if g.Lag < 0 {
					lag = 0
				}
				metrics.StreamLag.WithLabelValues(stream, group).Set(lag)
				metrics.StreamPending.WithLabelValues(stream, group).Set(float64(g.Pending))
			}
		}
		select {
		case <-ctx.Done():
			return nil
		case <-tick.C:
		}
	}
}
