package tweets

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"github.com/luke-h1/chirp/pkg/cachefill"
	"github.com/luke-h1/chirp/pkg/events"
	"github.com/luke-h1/chirp/pkg/feed"
	"github.com/luke-h1/chirp/pkg/metrics"
	"github.com/luke-h1/chirp/pkg/redisx"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/luke-h1/chirp/services/tweets/internal/db"
)

const (
	schema       = "tweets"
	maxTweetLen  = 280
	uniqueError  = "23505"
	foreignError = "23503"
)

var (
	ErrNotFound        = errors.New("tweet not found")
	ErrAlreadyRetweet  = errors.New("already retweeted")
	ErrRetweetNotFound = errors.New("retweet not found")
)

type ValidationError struct{ Msg string }

func (e ValidationError) Error() string { return e.Msg }

type Tweet struct {
	ID           snowflake.ID  `json:"id"`
	AuthorID     snowflake.ID  `json:"author_id"`
	Text         string        `json:"text"`
	ReplyToID    *snowflake.ID `json:"reply_to_id,omitempty"`
	RetweetOfID  *snowflake.ID `json:"retweet_of_id,omitempty"`
	LikeCount    int64         `json:"like_count"`
	RetweetCount int64         `json:"retweet_count"`
	ReplyCount   int64         `json:"reply_count"`
	CreatedAt    time.Time     `json:"created_at"`
	Retweeted    *Tweet        `json:"retweeted_tweet,omitempty"`
	Deleted      bool          `json:"deleted,omitempty"`
}

type IDGenerator interface {
	Next() (snowflake.ID, error)
}

type Config struct {
	BodyTTL       time.Duration
	CounterTTL    time.Duration
	FlushInterval time.Duration
	UserFeedCap   int
}

type Service struct {
	pool  *pgxpool.Pool
	q     *db.Queries
	qRead *db.Queries
	rdb   redis.UniversalClient
	ids   IDGenerator
	log   *slog.Logger
	cfg   Config
	fill  cachefill.Group
}

func New(pool, readPool *pgxpool.Pool, rdb redis.UniversalClient, ids IDGenerator, log *slog.Logger, cfg Config) (*Service, error) {
	if cfg.BodyTTL >= cfg.CounterTTL {
		return nil, fmt.Errorf("tweets: BodyTTL (%s) must be shorter than CounterTTL (%s)", cfg.BodyTTL, cfg.CounterTTL)
	}
	if readPool == nil {
		readPool = pool
	}
	return &Service{pool: pool, q: db.New(pool), qRead: db.New(readPool), rdb: rdb, ids: ids, log: log, cfg: cfg}, nil
}

func (s *Service) Create(ctx context.Context, author snowflake.ID, text string, replyTo *snowflake.ID) (Tweet, error) {
	text = strings.TrimSpace(text)
	if n := utf8.RuneCountInString(text); n == 0 || n > maxTweetLen {
		return Tweet{}, ValidationError{fmt.Sprintf("text must be 1 to %d characters", maxTweetLen)}
	}
	if replyTo != nil {
		parent, err := s.Get(ctx, []snowflake.ID{*replyTo})
		if err != nil {
			return Tweet{}, err
		}
		if _, ok := parent[*replyTo]; !ok {
			return Tweet{}, ErrNotFound
		}
	}
	return s.insert(ctx, Tweet{AuthorID: author, Text: text, ReplyToID: replyTo})
}

func (s *Service) Retweet(ctx context.Context, user, id snowflake.ID) (Tweet, error) {
	found, err := s.Get(ctx, []snowflake.ID{id})
	if err != nil {
		return Tweet{}, err
	}
	orig, ok := found[id]
	if !ok {
		return Tweet{}, ErrNotFound
	}
	if orig.RetweetOfID != nil {
		id = *orig.RetweetOfID
	}
	return s.insert(ctx, Tweet{AuthorID: user, RetweetOfID: &id})
}

func (s *Service) insert(ctx context.Context, t Tweet) (Tweet, error) {
	id, err := s.ids.Next()
	if err != nil {
		return Tweet{}, err
	}
	t.ID, t.CreatedAt = id, id.Time()
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if err := s.q.WithTx(tx).InsertTweet(ctx, db.InsertTweetParams{
			ID: int64(t.ID), AuthorID: int64(t.AuthorID), Text: t.Text,
			ReplyToID: toInt64(t.ReplyToID), RetweetOfID: toInt64(t.RetweetOfID),
		}); err != nil {
			return err
		}
		return events.Enqueue(ctx, tx, schema, events.StreamTweets, events.TweetCreated, events.TweetEvent{
			TweetID: t.ID, AuthorID: t.AuthorID, ReplyTo: t.ReplyToID, RetweetOf: t.RetweetOfID,
		})
	})
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok {
		switch pgErr.Code {
		case uniqueError:
			return Tweet{}, ErrAlreadyRetweet
		case foreignError:
			return Tweet{}, ErrNotFound
		}
	}
	if err != nil {
		return Tweet{}, err
	}

	pipe := s.rdb.Pipeline()
	s.cacheBody(ctx, pipe, t)
	if t.ReplyToID == nil {
		feed.Push(ctx, pipe, feed.UserKey(t.AuthorID), s.cfg.UserFeedCap, t.ID)
	}
	if _, err := pipe.Exec(ctx); err != nil {
		s.log.WarnContext(ctx, "post-create cache write failed", "tweet_id", t.ID, "err", err)
	}
	switch {
	case t.ReplyToID != nil:
		s.bump(ctx, *t.ReplyToID, fieldReplies, 1)
	case t.RetweetOfID != nil:
		s.bump(ctx, *t.RetweetOfID, fieldRetweets, 1)
	}
	return t, nil
}

func (s *Service) Delete(ctx context.Context, user, id snowflake.ID) error {
	var row db.SoftDeleteTweetRow
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var err error
		row, err = s.q.WithTx(tx).SoftDeleteTweet(ctx, db.SoftDeleteTweetParams{ID: int64(id), AuthorID: int64(user)})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		return events.Enqueue(ctx, tx, schema, events.StreamTweets, events.TweetDeleted, events.TweetEvent{TweetID: id, AuthorID: user})
	})
	if err != nil {
		return err
	}
	s.afterDelete(ctx, user, id)
	switch {
	case row.ReplyToID != nil:
		s.bump(ctx, snowflake.ID(*row.ReplyToID), fieldReplies, -1)
	case row.RetweetOfID != nil:
		s.bump(ctx, snowflake.ID(*row.RetweetOfID), fieldRetweets, -1)
	}
	return nil
}

func (s *Service) Unretweet(ctx context.Context, user, original snowflake.ID) error {
	var rtID snowflake.ID
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		id, err := s.q.WithTx(tx).SoftDeleteRetweet(ctx, db.SoftDeleteRetweetParams{AuthorID: int64(user), RetweetOfID: toInt64(&original)})
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrRetweetNotFound
		}
		if err != nil {
			return err
		}
		rtID = snowflake.ID(id)
		return events.Enqueue(ctx, tx, schema, events.StreamTweets, events.TweetDeleted, events.TweetEvent{TweetID: rtID, AuthorID: user})
	})
	if err != nil {
		return err
	}
	s.afterDelete(ctx, user, rtID)
	s.bump(ctx, original, fieldRetweets, -1)
	return nil
}

// afterDelete leaves the ID in followers' home timelines. The read path drops IDs whose body is a tombstone.
func (s *Service) afterDelete(ctx context.Context, author, id snowflake.ID) {
	pipe := s.rdb.Pipeline()
	s.cacheBody(ctx, pipe, Tweet{ID: id, Deleted: true})
	feed.Remove(ctx, pipe, feed.UserKey(author), id)
	if _, err := pipe.Exec(ctx); err != nil {
		s.log.WarnContext(ctx, "post-delete cache write failed", "tweet_id", id, "err", err)
	}
}

func (s *Service) Like(ctx context.Context, user, id snowflake.ID) error {
	row, err := s.q.GetTweet(ctx, int64(id))
	if errors.Is(err, pgx.ErrNoRows) || (err == nil && row.DeletedAt != nil) {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	n, err := s.q.InsertLike(ctx, db.InsertLikeParams{TweetID: int64(id), UserID: int64(user)})
	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == foreignError {
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if n == 1 {
		s.bump(ctx, id, fieldLikes, 1)
	}
	return nil
}

func (s *Service) Unlike(ctx context.Context, user, id snowflake.ID) error {
	n, err := s.q.DeleteLike(ctx, db.DeleteLikeParams{TweetID: int64(id), UserID: int64(user)})
	if err != nil {
		return err
	}
	if n == 1 {
		s.bump(ctx, id, fieldLikes, -1)
	}
	return nil
}

// Missing and deleted IDs are absent from the result.
func (s *Service) Get(ctx context.Context, ids []snowflake.ID) (map[snowflake.ID]Tweet, error) {
	out, err := s.bodies(ctx, ids)
	if err != nil {
		return nil, err
	}
	var originals []snowflake.ID
	for _, t := range out {
		if t.RetweetOfID != nil {
			if _, ok := out[*t.RetweetOfID]; !ok {
				originals = append(originals, *t.RetweetOfID)
			}
		}
	}
	extra, err := s.bodies(ctx, originals)
	if err != nil {
		return nil, err
	}
	all := make(map[snowflake.ID]Tweet, len(out)+len(extra))
	for id, t := range out {
		all[id] = t
	}
	for id, t := range extra {
		all[id] = t
	}
	s.overlayCounts(ctx, all)
	for id := range out {
		t := all[id]
		if t.RetweetOfID != nil {
			orig, ok := all[*t.RetweetOfID]
			if !ok {
				delete(out, id)
				continue
			}
			t.Retweeted = &orig
		}
		out[id] = t
	}
	return out, nil
}

func (s *Service) bodies(ctx context.Context, ids []snowflake.ID) (map[snowflake.ID]Tweet, error) {
	out := make(map[snowflake.ID]Tweet, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = bodyKey(id)
	}
	cached, err := redisx.MGet(ctx, s.rdb, keys)
	if err != nil {
		metrics.CacheError("tweet")
		s.log.WarnContext(ctx, "tweet cache read failed", "err", err)
		cached = make([]any, len(ids))
	}
	var missing []int64
	hits := 0
	for i, v := range cached {
		raw, ok := v.(string)
		var t Tweet
		if !ok || json.Unmarshal([]byte(raw), &t) != nil {
			missing = append(missing, int64(ids[i]))
			continue
		}
		hits++
		if !t.Deleted {
			out[t.ID] = t
		}
	}
	metrics.CacheHit("tweet", hits)
	metrics.CacheMiss("tweet", len(missing))
	if len(missing) == 0 {
		return out, nil
	}
	missKeys := make([]string, len(missing))
	for i, id := range missing {
		missKeys[i] = bodyKey(snowflake.ID(id))
	}
	_ = cachefill.Fill(ctx, &s.fill, s.rdb, missKeys, s.missingBodyKeys, s.loadBodyKeys)
	return s.readBodies(ctx, ids, out)
}

func (s *Service) missingBodyKeys(ctx context.Context, keys []string) ([]string, error) {
	cached, err := redisx.MGet(ctx, s.rdb, keys)
	if err != nil {
		return keys, err
	}
	var missing []string
	for i, v := range cached {
		raw, ok := v.(string)
		var t Tweet
		if !ok || json.Unmarshal([]byte(raw), &t) != nil {
			missing = append(missing, keys[i])
		}
	}
	return missing, nil
}

func (s *Service) loadBodyKeys(ctx context.Context, keys []string) error {
	missing := make([]int64, 0, len(keys))
	for _, key := range keys {
		id, err := parseBodyKey(key)
		if err != nil {
			return err
		}
		missing = append(missing, id)
	}
	rows, err := s.qRead.GetTweets(ctx, missing)
	if err != nil {
		return err
	}
	if len(rows) < len(missing) {
		rows, err = s.q.GetTweets(ctx, missing)
		if err != nil {
			return err
		}
	}
	found := make(map[int64]bool, len(rows))
	pipe := s.rdb.Pipeline()
	for _, r := range rows {
		found[r.ID] = true
		s.cacheBody(ctx, pipe, fromRow(r))
	}
	for _, id := range missing {
		if !found[id] {
			s.cacheBody(ctx, pipe, Tweet{ID: snowflake.ID(id), Deleted: true})
		}
	}
	if _, err := pipe.Exec(ctx); err != nil {
		s.log.WarnContext(ctx, "tweet cache write failed", "err", err)
	}
	return nil
}

func (s *Service) readBodies(ctx context.Context, ids []snowflake.ID, out map[snowflake.ID]Tweet) (map[snowflake.ID]Tweet, error) {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = bodyKey(id)
	}
	cached, err := redisx.MGet(ctx, s.rdb, keys)
	if err != nil {
		s.log.WarnContext(ctx, "tweet cache read failed", "err", err)
		cached = make([]any, len(ids))
	}
	var missing []int64
	for i, v := range cached {
		raw, ok := v.(string)
		var t Tweet
		if !ok || json.Unmarshal([]byte(raw), &t) != nil {
			missing = append(missing, int64(ids[i]))
			continue
		}
		if !t.Deleted {
			out[t.ID] = t
		}
	}
	if len(missing) == 0 {
		return out, nil
	}
	if err := s.loadBodyKeys(ctx, bodyKeys(missing)); err != nil {
		return nil, err
	}
	cached, err = redisx.MGet(ctx, s.rdb, bodyKeys(missing))
	if err != nil {
		return nil, err
	}
	for i, v := range cached {
		raw, ok := v.(string)
		var t Tweet
		if !ok || json.Unmarshal([]byte(raw), &t) != nil {
			continue
		}
		if t.ID == 0 {
			t.ID = snowflake.ID(missing[i])
		}
		if !t.Deleted {
			out[t.ID] = t
		}
	}
	return out, nil
}

func bodyKeys(ids []int64) []string {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = bodyKey(snowflake.ID(id))
	}
	return keys
}

func parseBodyKey(key string) (int64, error) {
	id, err := snowflake.Parse(key[len("tweet:"):])
	if err != nil {
		return 0, err
	}
	return int64(id), nil
}

func (s *Service) cacheBody(ctx context.Context, p redis.Pipeliner, t Tweet) {
	if t.Deleted {
		t = Tweet{ID: t.ID, Deleted: true}
	}
	t.Retweeted = nil
	b, _ := json.Marshal(t)
	p.Set(ctx, bodyKey(t.ID), b, cachefill.Jitter(s.cfg.BodyTTL))
}

func (s *Service) AuthorTweetIDs(ctx context.Context, author, before snowflake.ID, limit int) ([]snowflake.ID, error) {
	ids, err := feed.Page(ctx, s.rdb, feed.UserKey(author), before, limit)
	if err != nil {
		s.log.WarnContext(ctx, "user timeline read failed, using postgres", "err", err)
		ids = nil
	}
	if len(ids) == limit {
		return ids, nil
	}
	from := before
	if len(ids) > 0 {
		from = ids[len(ids)-1]
	}
	need := int32(limit - len(ids)) //nolint:gosec // limit is bounded by the caller
	rows, err := s.qRead.ListAuthorTweetIDs(ctx, db.ListAuthorTweetIDsParams{
		AuthorID: int64(author), Before: beforeOrMax(from), Limit: need,
	})
	if err != nil {
		return nil, err
	}
	if int32(len(rows)) < need { //nolint:gosec // len is bounded by need
		rows, err = s.q.ListAuthorTweetIDs(ctx, db.ListAuthorTweetIDsParams{
			AuthorID: int64(author), Before: beforeOrMax(from), Limit: need,
		})
		if err != nil {
			return nil, err
		}
	}
	for _, r := range rows {
		ids = append(ids, snowflake.ID(r))
	}
	return ids, nil
}

func (s *Service) Replies(ctx context.Context, id, before snowflake.ID, limit int) ([]snowflake.ID, error) {
	arg := db.ListReplyIDsParams{ReplyToID: toInt64(&id), Before: beforeOrMax(before), Limit: int32(limit)} //nolint:gosec // limit is bounded by the caller
	rows, err := s.qRead.ListReplyIDs(ctx, arg)
	if err != nil {
		return nil, err
	}
	if len(rows) < limit {
		rows, err = s.q.ListReplyIDs(ctx, arg)
		if err != nil {
			return nil, err
		}
	}
	out := make([]snowflake.ID, len(rows))
	for i, r := range rows {
		out[i] = snowflake.ID(r)
	}
	return out, nil
}

func fromRow(r db.TweetsTweet) Tweet {
	return Tweet{
		ID: snowflake.ID(r.ID), AuthorID: snowflake.ID(r.AuthorID), Text: r.Text,
		ReplyToID: fromInt64(r.ReplyToID), RetweetOfID: fromInt64(r.RetweetOfID),
		LikeCount: r.LikeCount, RetweetCount: r.RetweetCount, ReplyCount: r.ReplyCount,
		CreatedAt: r.CreatedAt, Deleted: r.DeletedAt != nil,
	}
}

func bodyKey(id snowflake.ID) string { return "tweet:" + id.String() }

func beforeOrMax(id snowflake.ID) int64 {
	if id == 0 {
		return 1<<63 - 1
	}
	return int64(id)
}

func toInt64(id *snowflake.ID) *int64 {
	if id == nil {
		return nil
	}
	v := int64(*id)
	return &v
}

func fromInt64(v *int64) *snowflake.ID {
	if v == nil {
		return nil
	}
	id := snowflake.ID(*v)
	return &id
}
