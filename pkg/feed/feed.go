// Package feed stores timelines as Redis sorted sets of tweet IDs.
//
// Every member has score 0 and is the ID padded to 19 digits, so Redis orders members
// lexicographically, which equals numeric order. A float64 score cannot hold a 63-bit
// snowflake exactly, and nearby IDs would collide.
package feed

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/redis/go-redis/v9"

	"github.com/luke-h1/chirp/pkg/snowflake"
)

const DefaultCap = 800

func HomeKey(userID snowflake.ID) string { return "htl:" + userID.String() }

func UserKey(userID snowflake.ID) string { return "utl:" + userID.String() }

func member(id snowflake.ID) string { return fmt.Sprintf("%019d", int64(id)) }

func Push(ctx context.Context, p redis.Pipeliner, key string, capacity int, ids ...snowflake.ID) {
	if len(ids) == 0 {
		return
	}
	zs := make([]redis.Z, len(ids))
	for i, id := range ids {
		zs[i] = redis.Z{Member: member(id)}
	}
	p.ZAdd(ctx, key, zs...)
	p.ZRemRangeByRank(ctx, key, 0, int64(-capacity-1))
}

func Remove(ctx context.Context, p redis.Pipeliner, key string, ids ...snowflake.ID) {
	if len(ids) == 0 {
		return
	}
	ms := make([]any, len(ids))
	for i, id := range ids {
		ms[i] = member(id)
	}
	p.ZRem(ctx, key, ms...)
}

func Page(ctx context.Context, rdb redis.Cmdable, key string, before snowflake.ID, limit int) ([]snowflake.ID, error) {
	start := "+"
	if before > 0 {
		start = "(" + member(before)
	}
	raw, err := rdb.ZRangeArgs(ctx, redis.ZRangeArgs{
		Key: key, Start: start, Stop: "-", ByLex: true, Rev: true, Count: int64(limit),
	}).Result()
	if err != nil {
		return nil, err
	}
	ids := make([]snowflake.ID, 0, len(raw))
	for _, m := range raw {
		v, err := strconv.ParseInt(m, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("feed: bad member %q in %s", m, key)
		}
		ids = append(ids, snowflake.ID(v))
	}
	return ids, nil
}

// PageMany reads one page from each key in one round trip. Each page uses the same cursor and limit,
// so a k-way merge of the pages gives a correct page of the union.
func PageMany(ctx context.Context, rdb redis.Cmdable, keys []string, before snowflake.ID, limit int) ([][]snowflake.ID, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	start := "+"
	if before > 0 {
		start = "(" + member(before)
	}
	pipe := rdb.Pipeline()
	cmds := make([]*redis.StringSliceCmd, len(keys))
	for i, k := range keys {
		cmds[i] = pipe.ZRangeArgs(ctx, redis.ZRangeArgs{Key: k, Start: start, Stop: "-", ByLex: true, Rev: true, Count: int64(limit)})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	out := make([][]snowflake.ID, len(keys))
	for i, c := range cmds {
		for _, m := range c.Val() {
			v, err := strconv.ParseInt(m, 10, 64)
			if err != nil {
				return nil, fmt.Errorf("feed: bad member %q in %s", m, keys[i])
			}
			out[i] = append(out[i], snowflake.ID(v))
		}
	}
	return out, nil
}

func Merge(limit int, pages ...[]snowflake.ID) []snowflake.ID {
	var all []snowflake.ID
	for _, p := range pages {
		all = append(all, p...)
	}
	slices.SortFunc(all, func(a, b snowflake.ID) int { return cmp.Compare(b, a) })
	all = slices.Compact(all)
	return all[:min(limit, len(all))]
}
