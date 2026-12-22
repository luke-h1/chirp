package fanout

import (
	"context"
	"fmt"
	"net/http"

	"github.com/luke-h1/chirp/pkg/feed"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/redis/go-redis/v9"
)

type UsersClient struct {
	HTTP *http.Client
	Base string
}

func (c UsersClient) FollowerIDs(ctx context.Context, user, cursor snowflake.ID, limit int) ([]snowflake.ID, snowflake.ID, error) {
	url := fmt.Sprintf("%s/internal/v1/users/%d/follower-ids?limit=%d", c.Base, user, limit)
	if cursor > 0 {
		url += "&cursor=" + cursor.String()
	}

	var out struct {
		IDs  []snowflake.ID `json:"ids"`
		Next *snowflake.ID  `json:"next_cursor"`
	}

	if err := httpx.DoJSON(ctx, c.HTTP, http.MethodGet, url, nil, &out); err != nil {
		return nil, 0, err
	}

	var next snowflake.ID
	if out.Next != nil {
		next = *out.Next
	}

	return out.IDs, next, nil
}

func (c UsersClient) FollowerCount(ctx context.Context, user snowflake.ID) (int64, error) {
	var out struct {
		Users []struct {
			FollowersCount int64 `json:"followers_count"`
		} `json:"users"`
	}

	if err := httpx.DoJSON(ctx, c.HTTP, http.MethodPost, c.Base+"/internal/v1/users/batch", map[string]any{"ids": []snowflake.ID{user}}, &out); err != nil {
		return 0, err
	}

	if len(out.Users) == 0 {
		return 0, fmt.Errorf("user %d not found", user)
	}
	return out.Users[0].FollowersCount, nil
}

type RedisTimelines struct {
	Redis redis.UniversalClient
	Cap   int
}

func (t RedisTimelines) PushToMany(ctx context.Context, keys []string, id snowflake.ID) error {
	if len(keys) == 0 {
		return nil
	}

	pipe := t.Redis.Pipeline()

	for _, k := range keys {
		feed.Push(ctx, pipe, k, t.Cap, id)
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (t RedisTimelines) Push(ctx context.Context, key string, ids []snowflake.ID) error {
	if len(ids) == 0 {
		return nil
	}
	pipe := t.Redis.Pipeline()
	feed.Push(ctx, pipe, key, t.Cap, ids...)
	_, err := pipe.Exec(ctx)
	return err
}

func (t RedisTimelines) Remove(ctx context.Context, key string, ids []snowflake.ID) error {
	if len(ids) == 0 {
		return nil
	}
	pipe := t.Redis.Pipeline()
	feed.Remove(ctx, pipe, key, ids...)
	_, err := pipe.Exec(ctx)
	return err
}

func (t RedisTimelines) Recent(ctx context.Context, key string, n int) ([]snowflake.ID, error) {
	return feed.Page(ctx, t.Redis, key, 0, n)
}
