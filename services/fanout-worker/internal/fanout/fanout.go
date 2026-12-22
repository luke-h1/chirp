package fanout

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/luke-h1/chirp/pkg/events"
	"github.com/luke-h1/chirp/pkg/feed"
	"github.com/luke-h1/chirp/pkg/snowflake"
)

type Graph interface {
	FollowerCount(ctx context.Context, user snowflake.ID) (int64, error)
	FollowerIDs(ctx context.Context, user, cursor snowflake.ID, limit int) (ids []snowflake.ID, next snowflake.ID, err error)
}

type Timelines interface {
	PushToMany(ctx context.Context, keys []string, id snowflake.ID) error
	Push(ctx context.Context, key string, ids []snowflake.ID) error
	Remove(ctx context.Context, key string, ids []snowflake.ID) error
	Recent(ctx context.Context, key string, n int) ([]snowflake.ID, error)
}

type Config struct {
	// CelebrityThreshold is authors with at least x amount of followers are not fanned out.
	// Their tweets are merged into home timelines at read time.
	CelebrityThreshold int64
	PageSize           int
	Backfill           int
	UnfollowScan       int
}

type Fanout struct {
	graph Graph
	tl    Timelines
	log   *slog.Logger
	cfg   Config
}

func New(g Graph, tl Timelines, log *slog.Logger, cfg Config) *Fanout {
	return &Fanout{
		graph: g,
		tl:    tl,
		log:   log,
		cfg:   cfg,
	}
}

// ZADD & ZREM are idempotent safe so no need to handle it in this function
func (f *Fanout) Handle(ctx context.Context, m events.Message) error {
	switch m.Type {
	case events.TweetCreated:
		var e events.TweetEvent
		if err := m.Decode(&e); err != nil {
			return f.drop(ctx, m, err)
		}
		return f.tweetCreated(ctx, e)

	case events.UserFollowed, events.UserUnfollowed:
		var e events.FollowEvent
		if err := m.Decode(&e); err != nil {
			return f.drop(ctx, m, err)
		}
		recent, err := f.tl.Recent(ctx, feed.UserKey(e.FolloweeID), f.scan(m.Type))
		if err != nil {
			return err
		}

		home := feed.HomeKey(e.FollowerID)
		if m.Type == events.UserFollowed {
			return f.tl.Push(ctx, home, recent)
		}
		return f.tl.Remove(ctx, home, recent)

	default:
		return nil
	}
}

func (f *Fanout) scan(typ string) int {
	if typ == events.UserFollowed {
		return f.cfg.Backfill
	}
	return f.cfg.UnfollowScan
}

func (f *Fanout) tweetCreated(ctx context.Context, e events.TweetEvent) error {
	if e.ReplyTo != nil {
		return nil
	}
	if err := f.tl.PushToMany(ctx, []string{feed.HomeKey(e.AuthorID)}, e.TweetID); err != nil {
		return err
	}

	followers, err := f.graph.FollowerCount(ctx, e.AuthorID)
	if err != nil {
		return fmt.Errorf("follower count of %d: %w", e.AuthorID, err)
	}
	if followers >= f.cfg.CelebrityThreshold {
		f.log.DebugContext(ctx, "celebrity, skipping fan-out", "tweet_id", e.TweetID, "author_id", e.AuthorID, "followers", followers)
		return nil
	}

	var cursor snowflake.ID
	total := 0

	for {
		ids, next, err := f.graph.FollowerIDs(ctx, e.AuthorID, cursor, f.cfg.PageSize)
		if err != nil {
			return fmt.Errorf("followers of %d: %w", e.AuthorID, err)
		}
		keys := make([]string, len(ids))
		for i, id := range ids {
			keys[i] = feed.HomeKey(id)
		}
		if err := f.tl.PushToMany(ctx, keys, e.TweetID); err != nil {
			return err
		}
		total += len(ids)
		if next == 0 {
			break
		}
		cursor = next

	}
	f.log.DebugContext(ctx, "fanned out", "tweet_id", e.TweetID, "author_id", e.AuthorID, "followers", total)
	return nil
}

// drop acks a message that can never succeed, so it does not retry forever.
func (f *Fanout) drop(ctx context.Context, m events.Message, err error) error {
	f.log.ErrorContext(ctx, "dropping malformed event", "id", m.ID, "type", m.Type, "err", err)
	return nil
}
