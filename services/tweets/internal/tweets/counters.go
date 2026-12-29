package tweets

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/luke-h1/chirp/services/tweets/internal/db"
	"github.com/redis/go-redis/v9"
)

const (
	dirtyKey      = "tc:dirty"
	fieldLikes    = "likes"
	fieldRetweets = "retweets"
	fieldReplies  = "replies"
	flushBatch    = 500
)

var counterFields = []string{fieldLikes, fieldRetweets, fieldReplies}

var incrScript = redis.NewScript(`
if redis.call("EXISTS", KEYS[1]) == 0 then
  return false
end
local v = redis.call("HINCRBY", KEYS[1], ARGV[1], ARGV[2])
redis.call("PERSIST", KEYS[1])
return v`)

func counterKey(id snowflake.ID) string { return "tc:" + id.String() }

func (s *Service) bump(ctx context.Context, id snowflake.ID, field string, delta int64) {
	key := counterKey(id)
	for range 2 {
		err := incrScript.Run(ctx, s.rdb, []string{key}, field, delta).Err()
		if err == nil {
			if err := s.rdb.SAdd(ctx, dirtyKey, id.String()).Err(); err != nil {
				s.log.WarnContext(ctx, "counter dirty mark failed", "tweet_id", id, "err", err)
			}
			return
		}

		if !errors.Is(err, redis.Nil) {
			s.log.WarnContext(ctx, "counter increment failed", "tweet_id", id, "err", err)
			return
		}
		if err := s.seedCounter(ctx, id); err != nil {
			s.log.WarnContext(ctx, "counter seed failed", "tweet_id", id, "err", err)
			return
		}
	}
}

func (s *Service) seedCounter(ctx context.Context, id snowflake.ID) error {
	row, err := s.q.GetTweet(ctx, int64(id))
	if err != nil {
		return err
	}
	key := counterKey(id)
	pipe := s.rdb.TxPipeline()
	pipe.HSetNX(ctx, key, fieldLikes, row.LikeCount)
	pipe.HSetNX(ctx, key, fieldRetweets, row.RetweetCount)
	pipe.HSetNX(ctx, key, fieldReplies, row.ReplyCount)
	pipe.Expire(ctx, key, s.cfg.CounterTTL)
	_, err = pipe.Exec(ctx)
	return err
}

func (s *Service) overlayCounts(ctx context.Context, tweets map[snowflake.ID]Tweet) {
	if len(tweets) == 0 {
		return
	}
	pipe := s.rdb.Pipeline()
	cmds := make(map[snowflake.ID]*redis.SliceCmd, len(tweets))

	for id := range tweets {
		cmds[id] = pipe.HMGet(ctx, counterKey(id), counterFields...)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		s.log.WarnContext(ctx, "counter read failed, using postgres counts", "err", err)
		return
	}
	for id, cmd := range cmds {
		vals := cmd.Val()
		counts, ok := parseCounts(vals)
		if !ok {
			continue
		}
		t := tweets[id]
		t.LikeCount, t.RetweetCount, t.ReplyCount = counts[0], counts[1], counts[2]
		tweets[id] = t
	}
}

func parseCounts(vals []any) ([3]int64, bool) {
	var out [3]int64
	if len(vals) != 3 {
		return out, false
	}
	for i, v := range vals {
		s, ok := v.(string)
		if !ok {
			return out, false
		}
		n, err := strconv.ParseInt(s, 10, 64)
		if err != nil {
			return out, false
		}
		out[i] = n
	}
	return out, true
}

// SPOP gives each ID to one replica, so many replicas can run the flusher.
func (s *Service) RunFlusher(ctx context.Context) error {
	t := time.NewTicker(s.cfg.FlushInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			s.flush(context.WithoutCancel(ctx))
			return nil
		case <-t.C:
		}
		for s.flush(ctx) == flushBatch {
		}
	}
}

func (s *Service) flush(ctx context.Context) int {
	ids, err := s.rdb.SPopN(ctx, dirtyKey, flushBatch).Result()
	if err != nil || len(ids) == 0 {
		return 0
	}
	pipe := s.rdb.Pipeline()
	cmds := make([]*redis.SliceCmd, len(ids))
	for i, raw := range ids {
		cmds[i] = pipe.HMGet(ctx, "tc:"+raw, counterFields...)
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		s.requeue(ctx, ids, err)
		return 0
	}
	var p db.SetCountsParams
	var flushed []string
	for i, raw := range ids {
		counts, ok := parseCounts(cmds[i].Val())
		id, err := strconv.ParseInt(raw, 10, 64)
		if !ok || err != nil {
			continue
		}
		p.Ids = append(p.Ids, id)
		p.Likes = append(p.Likes, counts[0])
		p.Retweets = append(p.Retweets, counts[1])
		p.Replies = append(p.Replies, counts[2])
		flushed = append(flushed, raw)
	}
	if err := s.q.SetCounts(ctx, p); err != nil {
		s.requeue(ctx, ids, err)
		return 0
	}
	pipe = s.rdb.Pipeline()
	for _, raw := range flushed {
		pipe.Expire(ctx, "tc:"+raw, s.cfg.CounterTTL)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		s.log.WarnContext(ctx, "counter expire failed", "err", err)
	}
	return len(ids)
}

func (s *Service) requeue(ctx context.Context, ids []string, cause error) {
	s.log.ErrorContext(ctx, "counter flush failed, requeueing", "count", len(ids), "err", cause)
	members := make([]any, len(ids))
	for i, id := range ids {
		members[i] = id
	}
	if err := s.rdb.SAdd(ctx, dirtyKey, members...).Err(); err != nil {
		s.log.ErrorContext(ctx, "counter requeue failed", "err", err)
	}
}

func (s *Service) Recount(ctx context.Context, id snowflake.ID) error {
	c, err := s.q.RecountTweet(ctx, int64(id))
	if err != nil {
		return err
	}
	if err := s.q.SetCounts(ctx, db.SetCountsParams{
		Ids: []int64{int64(id)}, Likes: []int64{c.Likes}, Retweets: []int64{c.Retweets}, Replies: []int64{c.Replies},
	}); err != nil {
		return err
	}
	return s.rdb.Del(ctx, counterKey(id)).Err()
}
