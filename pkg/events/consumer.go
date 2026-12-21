package events

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"time"

	"github.com/luke-h1/chirp/pkg/requestid"
	"github.com/redis/go-redis/v9"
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

	args := make([]string, 0, 2*len(c.Streams))
	args = append(args, c.Streams...)
	for range c.Streams {
		args = append(args, ">")
	}

	lastClaim := time.Now()
	for ctx.Err() == nil {
		if time.Since(lastClaim) > claimIdle/2 {
			c.claim(ctx, claimIdle, count)
			lastClaim = time.Now()
		}

		res, err := c.Redis.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.Group,
			Consumer: c.Name,
			Streams:  args,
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
			c.Log.ErrorContext(ctx, "xreadgroup failed", "err", err)
			time.Sleep(time.Second)
			continue
		}
		for _, s := range res {
			for _, m := range s.Messages {
				c.handle(ctx, s.Stream, m)
			}
		}
	}
	c.leave(context.WithoutCancel(ctx))
	return nil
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

func (c *Consumer) claim(ctx context.Context, idle time.Duration, count int64) {
	for _, s := range c.Streams {
		msgs, _, err := c.Redis.XAutoClaim(ctx, &redis.XAutoClaimArgs{
			Stream:   s,
			Group:    c.Group,
			Consumer: c.Name,
			MinIdle:  idle,
			Start:    "0-0",
			Count:    count,
		}).Result()

		if err != nil {
			c.Log.ErrorContext(ctx, "xautoclaimfailed", "stream", s, "err", err)
			continue
		}

		for _, m := range msgs {
			c.handle(ctx, s, m)
		}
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
		c.Log.ErrorContext(ctx, "event handler failed, will retry", "stream", stream, "id", raw.ID, "type", typ, "err", err)
		return
	}
	if err := c.Redis.XAck(ctx, stream, c.Group, raw.ID).Err(); err != nil {
		c.Log.ErrorContext(ctx, "xack failed", "stream", stream, "id", raw.ID, "err", err)
	}
}
