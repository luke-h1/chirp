package timeline

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/luke-h1/chirp/pkg/cachefill"
	"github.com/luke-h1/chirp/pkg/feed"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/metrics"
	"github.com/luke-h1/chirp/pkg/redisx"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/redis/go-redis/v9"
)

type Author struct {
	ID          snowflake.ID `json:"id"`
	Handle      string       `json:"handle"`
	DisplayName string       `json:"display_name"`
}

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
	Author       *Author       `json:"author,omitempty"`
	Deleted      bool          `json:"deleted,omitempty"`
}

type Page struct {
	Tweets     []Tweet       `json:"tweets"`
	NextCursor *snowflake.ID `json:"next_cursor"`
}

type Config struct {
	TweetsURL          string
	UsersURL           string
	CelebrityThreshold int64
	CelebrityCacheTTL  time.Duration
}

type Service struct {
	rdb  redis.UniversalClient
	http *http.Client
	cfg  Config
	log  *slog.Logger
	fill cachefill.Group
}

func New(rdb redis.UniversalClient, c *http.Client, cfg Config, log *slog.Logger) *Service {
	return &Service{rdb: rdb, http: c, cfg: cfg, log: log}
}

func (s *Service) Home(ctx context.Context, user, cursor snowflake.ID, limit int) (Page, error) {
	celebs, err := s.celebritiesFollowed(ctx, user)
	if err != nil {
		s.log.WarnContext(ctx, "celebrity lookup failed, serving pushed timeline only", "err", err)
	}

	keys := make([]string, 0, len(celebs)+1)
	keys = append(keys, feed.HomeKey(user))

	for _, c := range celebs {
		keys = append(keys, feed.UserKey(c))
	}

	pages, err := feed.PageMany(ctx, s.rdb, keys, cursor, limit)
	if err != nil {
		return Page{}, err
	}
	return s.hydrate(ctx, feed.Merge(limit, pages...), limit)
}

func (s *Service) celebritiesFollowed(ctx context.Context, user snowflake.ID) ([]snowflake.ID, error) {
	key := "celebs:" + user.String()
	if raw, err := s.rdb.Get(ctx, key).Bytes(); err == nil {
		var ids []snowflake.ID
		if json.Unmarshal(raw, &ids) == nil {
			metrics.CacheHit("celebrity", 1)
			return ids, nil
		}
	}
	metrics.CacheMiss("celebrity", 1)
	_ = cachefill.Fill(ctx, &s.fill, s.rdb, []string{key}, s.missingCelebrityKeys, func(ctx context.Context, _ []string) error {
		return s.loadCelebrities(ctx, user, key)
	})
	raw, err := s.rdb.Get(ctx, key).Bytes()
	if err != nil {
		return s.fetchCelebrities(ctx, user)
	}
	var ids []snowflake.ID
	if json.Unmarshal(raw, &ids) != nil {
		return s.fetchCelebrities(ctx, user)
	}
	return ids, nil
}

func (s *Service) missingCelebrityKeys(ctx context.Context, keys []string) ([]string, error) {
	var missing []string
	for _, key := range keys {
		if err := s.rdb.Get(ctx, key).Err(); err != nil {
			missing = append(missing, key)
		}
	}
	return missing, nil
}

func (s *Service) loadCelebrities(ctx context.Context, user snowflake.ID, key string) error {
	ids, err := s.fetchCelebrities(ctx, user)
	if err != nil {
		return err
	}
	b, _ := json.Marshal(ids)
	if err := s.rdb.Set(ctx, key, b, cachefill.Jitter(s.cfg.CelebrityCacheTTL)).Err(); err != nil {
		s.log.WarnContext(ctx, "celebrity cache write failed", "err", err)
	}
	return nil
}

func (s *Service) fetchCelebrities(ctx context.Context, user snowflake.ID) ([]snowflake.ID, error) {
	url := fmt.Sprintf("%s/internal/v1/users/%d/following-ids?min_followers=%d", s.cfg.UsersURL, user, s.cfg.CelebrityThreshold)

	var out struct {
		IDs []snowflake.ID `json:"ids"`
	}

	if err := httpx.DoJSON(ctx, s.http, http.MethodGet, url, nil, &out); err != nil {
		return nil, err
	}

	if out.IDs == nil {
		out.IDs = []snowflake.ID{}
	}
	return out.IDs, nil
}

func (s *Service) hydrate(ctx context.Context, ids []snowflake.ID, limit int) (Page, error) {
	page := Page{Tweets: []Tweet{}}
	if len(ids) == 0 {
		return page, nil
	}
	if len(ids) == limit {
		c := ids[len(ids)-1]
		page.NextCursor = &c
	}

	tweets, err := s.loadTweets(ctx, ids)
	if err != nil {
		return Page{}, err
	}
	authors, err := s.loadAuthors(ctx, tweets)
	if err != nil {
		return Page{}, err
	}
	for _, t := range tweets {
		t.Author = authors[t.AuthorID]
		if t.Retweeted != nil {
			rt := *t.Retweeted
			rt.Author = authors[rt.AuthorID]
			t.Retweeted = &rt
		}
		page.Tweets = append(page.Tweets, t)
	}
	return page, nil
}

func (s *Service) loadTweets(ctx context.Context, ids []snowflake.ID) ([]Tweet, error) {
	if tweets, ok := s.tweetsFromCache(ctx, ids); ok {
		return tweets, nil
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = "tweet:" + id.String()
	}
	_ = s.fill.DoKeys(ctx, keys, func(owned []string) error {
		return s.loadTweetKeys(ctx, owned)
	})
	if tweets, ok := s.tweetsFromCache(ctx, ids); ok {
		return tweets, nil
	}
	return s.fetchTweets(ctx, ids)
}

func (s *Service) loadTweetKeys(ctx context.Context, keys []string) error {
	ids := make([]snowflake.ID, 0, len(keys))
	for _, key := range keys {
		id, err := snowflake.Parse(key[len("tweet:"):])
		if err != nil {
			return err
		}
		ids = append(ids, id)
	}
	_, err := s.fetchTweets(ctx, ids)
	return err
}

func (s *Service) fetchTweets(ctx context.Context, ids []snowflake.ID) ([]Tweet, error) {
	var tw struct {
		Tweets []Tweet `json:"tweets"`
	}
	if err := httpx.DoJSON(ctx, s.http, http.MethodPost, s.cfg.TweetsURL+"/internal/v1/tweets/batch", map[string]any{"ids": ids}, &tw); err != nil {
		return nil, fmt.Errorf("tweets batch: %w", err)
	}
	return tw.Tweets, nil
}

func (s *Service) tweetsFromCache(ctx context.Context, ids []snowflake.ID) ([]Tweet, bool) {
	bodies, ok := s.cachedTweets(ctx, ids)
	if !ok {
		return nil, false
	}
	var missing []snowflake.ID
	seen := make(map[snowflake.ID]bool, len(ids))
	for _, id := range ids {
		seen[id] = true
	}
	for _, t := range bodies {
		if t.RetweetOfID != nil && !seen[*t.RetweetOfID] {
			missing = append(missing, *t.RetweetOfID)
			seen[*t.RetweetOfID] = true
		}
	}
	if len(missing) > 0 {
		extra, ok := s.cachedTweets(ctx, missing)
		if !ok {
			return nil, false
		}
		for id, t := range extra {
			bodies[id] = t
		}
	}
	s.overlayCounts(ctx, bodies)

	out := make([]Tweet, 0, len(ids))
	for _, id := range ids {
		t, ok := bodies[id]
		if !ok || t.Deleted {
			continue
		}
		if t.RetweetOfID != nil {
			orig, ok := bodies[*t.RetweetOfID]
			if !ok || orig.Deleted {
				return nil, false
			}
			t.Retweeted = &orig
		}
		out = append(out, t)
	}
	return out, true
}

func (s *Service) cachedTweets(ctx context.Context, ids []snowflake.ID) (map[snowflake.ID]Tweet, bool) {
	if len(ids) == 0 {
		return map[snowflake.ID]Tweet{}, true
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = "tweet:" + id.String()
	}
	vals, err := redisx.MGet(ctx, s.rdb, keys)
	if err != nil {
		metrics.CacheError("timeline_tweet")
		return nil, false
	}
	out := make(map[snowflake.ID]Tweet, len(ids))
	for i, v := range vals {
		raw, ok := v.(string)
		if !ok {
			metrics.CacheMiss("timeline_tweet", 1)
			return nil, false
		}
		metrics.CacheHit("timeline_tweet", 1)
		var t Tweet
		if json.Unmarshal([]byte(raw), &t) != nil {
			return nil, false
		}
		if t.ID == 0 {
			t.ID = ids[i]
		}
		out[ids[i]] = t
	}
	return out, true
}

func (s *Service) overlayCounts(ctx context.Context, tweets map[snowflake.ID]Tweet) {
	if len(tweets) == 0 {
		return
	}
	pipe := s.rdb.Pipeline()
	cmds := make(map[snowflake.ID]*redis.SliceCmd, len(tweets))
	for id := range tweets {
		cmds[id] = pipe.HMGet(ctx, "tc:"+id.String(), "likes", "retweets", "replies")
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return
	}
	for id, cmd := range cmds {
		vals := cmd.Val()
		if len(vals) != 3 {
			continue
		}
		t := tweets[id]
		if n, ok := parseCount(vals[0]); ok {
			t.LikeCount = n
		}
		if n, ok := parseCount(vals[1]); ok {
			t.RetweetCount = n
		}
		if n, ok := parseCount(vals[2]); ok {
			t.ReplyCount = n
		}
		tweets[id] = t
	}
}

func parseCount(v any) (int64, bool) {
	s, ok := v.(string)
	if !ok || s == "" {
		return 0, false
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

func (s *Service) loadAuthors(ctx context.Context, tweets []Tweet) (map[snowflake.ID]*Author, error) {
	authorSet := map[snowflake.ID]bool{}
	for _, t := range tweets {
		authorSet[t.AuthorID] = true
		if t.Retweeted != nil {
			authorSet[t.Retweeted.AuthorID] = true
		}
	}
	ids := make([]snowflake.ID, 0, len(authorSet))
	for id := range authorSet {
		ids = append(ids, id)
	}
	authors := s.authorsFromCache(ctx, ids)
	if len(authors) == len(ids) {
		return authors, nil
	}
	missing := make([]snowflake.ID, 0, len(ids)-len(authors))
	keys := make([]string, 0, len(ids)-len(authors))
	for _, id := range ids {
		if authors[id] == nil {
			missing = append(missing, id)
			keys = append(keys, "user:"+id.String())
		}
	}
	_ = s.fill.DoKeys(ctx, keys, func(owned []string) error {
		return s.loadUserKeys(ctx, owned)
	})
	authors = s.authorsFromCache(ctx, ids)
	if len(authors) == len(ids) {
		return authors, nil
	}
	missing = missing[:0]
	for _, id := range ids {
		if authors[id] == nil {
			missing = append(missing, id)
		}
	}
	fetched, err := s.fetchAuthors(ctx, missing)
	if err != nil {
		return nil, err
	}
	for id, a := range fetched {
		authors[id] = a
	}
	return authors, nil
}

func (s *Service) loadUserKeys(ctx context.Context, keys []string) error {
	ids := make([]snowflake.ID, 0, len(keys))
	for _, key := range keys {
		id, err := snowflake.Parse(key[len("user:"):])
		if err != nil {
			return err
		}
		ids = append(ids, id)
	}
	_, err := s.fetchAuthors(ctx, ids)
	return err
}

func (s *Service) fetchAuthors(ctx context.Context, ids []snowflake.ID) (map[snowflake.ID]*Author, error) {
	var us struct {
		Users []Author `json:"users"`
	}
	if err := httpx.DoJSON(ctx, s.http, http.MethodPost, s.cfg.UsersURL+"/internal/v1/users/batch", map[string]any{"ids": ids}, &us); err != nil {
		return nil, fmt.Errorf("users batch: %w", err)
	}
	out := make(map[snowflake.ID]*Author, len(us.Users))
	for i := range us.Users {
		out[us.Users[i].ID] = &us.Users[i]
	}
	return out, nil
}

func (s *Service) authorsFromCache(ctx context.Context, ids []snowflake.ID) map[snowflake.ID]*Author {
	out := make(map[snowflake.ID]*Author, len(ids))
	if len(ids) == 0 {
		return out
	}
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = "user:" + id.String()
	}
	vals, err := redisx.MGet(ctx, s.rdb, keys)
	if err != nil {
		metrics.CacheError("timeline_user")
		return out
	}
	for i, v := range vals {
		raw, ok := v.(string)
		if !ok {
			metrics.CacheMiss("timeline_user", 1)
			continue
		}
		metrics.CacheHit("timeline_user", 1)
		var a Author
		if json.Unmarshal([]byte(raw), &a) != nil {
			continue
		}
		if a.ID == 0 {
			a.ID = ids[i]
		}
		out[ids[i]] = &a
	}
	return out
}

func (s *Service) authorTweetIDs(ctx context.Context, author, cursor snowflake.ID, limit int) ([]snowflake.ID, error) {
	url := fmt.Sprintf("%s/internal/v1/authors/%d/tweet-ids?limit=%d", s.cfg.TweetsURL, author, limit)
	if cursor > 0 {
		url += "&cursor=" + cursor.String()
	}
	var out struct {
		IDs []snowflake.ID `json:"ids"`
	}
	err := httpx.DoJSON(ctx, s.http, http.MethodGet, url, nil, &out)
	return out.IDs, err
}

func (s *Service) User(ctx context.Context, user, cursor snowflake.ID, limit int) (Page, error) {
	ids, err := s.authorTweetIDs(ctx, user, cursor, limit)
	if err != nil {
		return Page{}, err
	}
	return s.hydrate(ctx, ids, limit)
}
