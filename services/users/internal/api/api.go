package api

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/events"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/luke-h1/chirp/services/users/internal/db"
	"github.com/redis/go-redis/v9"
)

const (
	schema          = "users"
	profileTTL      = 5 * time.Minute
	maxIDPage       = 5000
	foreignKeyError = "23503"
)

type Profile struct {
	ID             snowflake.ID `json:"id"`
	Handle         string       `json:"handle"`
	DisplayName    string       `json:"display_name"`
	Bio            string       `json:"bio"`
	FollowersCount int64        `json:"followers_count"`
	FollowingCount int64        `json:"following_count"`
	CreatedAt      time.Time    `json:"created_at"`
}

func toProfile(p db.UsersProfile) Profile {
	return Profile{
		ID: snowflake.ID(p.ID), Handle: p.Handle, DisplayName: p.DisplayName, Bio: p.Bio,
		FollowersCount: p.FollowersCount, FollowingCount: p.FollowingCount, CreatedAt: p.CreatedAt,
	}
}

type API struct {
	pool *pgxpool.Pool
	q    *db.Queries
	rdb  *redis.Client
	log  *slog.Logger
}

func New(pool *pgxpool.Pool, rdb *redis.Client, log *slog.Logger) *API {
	return &API{pool: pool, q: db.New(pool), rdb: rdb, log: log}
}

func (a *API) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/users/{handle}", a.getByHandle)
	mux.HandleFunc("/PATCH /v1/users/me", a.updateMe)
	mux.HandleFunc("POST /v1/users/{id}/follow", a.follow)
	mux.HandleFunc("DELETE /v1/users/{id}/follow", a.unfollow)
	mux.HandleFunc("GET /v1/users/{id}/following", a.listProfiles(func(ctx context.Context, id, before int64, limit int32) ([]int64, error) {
		return a.q.ListFollowing(ctx, db.ListFollowingParams{FollowerID: id, Before: before, Limit: limit})
	}))

	mux.HandleFunc("POST /internal/v1/users", a.create)
	mux.HandleFunc("POST /internal/v1/users/batch", a.batch)
	mux.HandleFunc("GET /internal/v1/users/{id}/follower-ids", a.followerIDs)
	mux.HandleFunc("GET /internal/v1/users/{id}/following-ids", a.followingIDs)
}

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	var req struct {
		ID     snowflake.ID `json:"id"`
		Handle string       `json:"handle"`
	}

	if err := httpx.ReadJSON(w, r, &req); err != nil || req.ID == 0 || req.Handle == "" {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "id and handle are required")
		return
	}

	if err := a.q.CreateProfile(r.Context(), db.CreateProfileParams{ID: int64(req.ID), Handle: req.Handle}); err != nil {
		a.internal(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) followingIDs(w http.ResponseWriter, r *http.Request) {
	id, ok := httpx.PathID(r, "id")
	minFollowers, err := strconv.ParseInt(r.URL.Query().Get("min_followers"), 10, 64)
	if !ok || err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid id or min_followers")
		return
	}
	ids, err := a.q.ListFollowingWithMinFollowers(r.Context(), db.ListFollowingWithMinFollowersParams{
		FollowerID:   int64(id),
		MinFollowers: minFollowers,
	})

	if err != nil {
		a.internal(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"ids": toIDs(ids)})

}

func (a *API) getByHandle(w http.ResponseWriter, r *http.Request) {
	p, err := a.q.GetProfileByHandle(r.Context(), r.PathValue("handle"))
	if errors.Is(err, pgx.ErrNoRows) {
		httpx.WriteError(w, http.StatusNotFound, "not_found", "user not found")
		return
	}

	if err != nil {
		a.internal(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, toProfile(p))
}

func (a *API) updateMe(w http.ResponseWriter, r *http.Request) {
	me, ok := authjwt.PrincipalFrom(r.Context())
	if !ok {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", "missing identity")
		return
	}

	var req struct {
		DisplayName string `json:"display_name"`
		Bio         string `json:"bio"`
	}

	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	if len(req.DisplayName) > 50 || len(req.Bio) > 160 {
		httpx.WriteError(w, http.StatusBadRequest, "invalid", "display_name max 50, bio max 160")
		return
	}

	p, err := a.q.UpdateProfile(r.Context(), db.UpdateProfileParams{
		ID:          int64(me.UserID),
		DisplayName: req.DisplayName,
		Bio:         req.Bio,
	})

	if err != nil {
		a.internal(w, r, err)
		return
	}
	a.invalidate(r.Context(), me.UserID)
	httpx.WriteJSON(w, http.StatusOK, toProfile(p))
}

func (a *API) follow(w http.ResponseWriter, r *http.Request)   { a.setFollow(w, r, true) }
func (a *API) unfollow(w http.ResponseWriter, r *http.Request) { a.setFollow(w, r, false) }

func (a *API) setFollow(w http.ResponseWriter, r *http.Request, follow bool) {
	me, ok := authjwt.PrincipalFrom(r.Context())
	if !ok {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", "missing identity")
		return
	}

	target, ok := httpx.PathID(r, "id")
	if !ok {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid user id")
		return
	}

	if target == me.UserID {
		httpx.WriteError(w, http.StatusBadRequest, "invalid", "you cannot follow yourself")
		return
	}

	ctx := r.Context()
	err := pgx.BeginFunc(ctx, a.pool, func(tx pgx.Tx) error {
		q := a.q.WithTx(tx)

		var (
			n     int64
			err   error
			delta int64 = 1
			typ         = events.UserFollowed
		)

		if follow {
			n, err = q.InsertFollow(ctx, db.InsertFollowParams{
				FollowerID: int64(me.UserID),
				FolloweeID: int64(target),
			})
		} else {
			n, err = q.DeleteFollow(ctx, db.DeleteFollowParams{FollowerID: int64(me.UserID), FolloweeID: int64(target)})
			delta, typ = -1, events.UserUnfollowed
		}

		if err != nil || n == 0 {
			return err
		}

		if err := q.AddFollowCounts(ctx, db.AddFollowCountsParams{FollowerID: int64(me.UserID), FolloweeID: int64(target), Delta: delta}); err != nil {
			return err
		}
		return events.Enqueue(ctx, tx, schema, events.StreamGraph, typ, events.FollowEvent{FollowerID: me.UserID, FolloweeID: target})
	})

	if pgErr, ok := errors.AsType[*pgconn.PgError](err); ok && pgErr.Code == foreignKeyError {
		httpx.WriteError(w, http.StatusNotFound, "not_found", "user not found")
		return
	}
	if err != nil {
		a.internal(w, r, err)
		return
	}
	a.invalidate(ctx, me.UserID, target)
	w.WriteHeader(http.StatusNoContent)
}

type edgeList func(ctx context.Context, id, before int64, limit int32) ([]int64, error)

func (a *API) listProfiles(list edgeList) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		id, ok := httpx.PathID(r, "id")
		cursor, err := httpx.Cursor(r)
		if !ok || err != nil {
			httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid id or cursor")
			return
		}

		limit := httpx.Limit(r)
		ids, err := list(r.Context(), int64(id), before(cursor), int32(limit))
		if err != nil {
			a.internal(w, r, err)
			return
		}
		profiles, err := a.profiles(r.Context(), toIDs(ids))
		if err != nil {
			a.internal(w, r, err)
			return
		}
		profiles, err = a.profiles(r.Context(), toIDs(ids))
		if err != nil {
			a.internal(w, r, err)
			return
		}
		out := make([]Profile, 0, len(ids))
		for _, id := range ids {
			if p, ok := profiles[snowflake.ID(id)]; ok {
				out = append(out, p)
			}
		}
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"users": out, "next_cursor": nextCursor(ids, limit)})
	}
}

func (a *API) batch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDs []snowflake.ID `json:"ids"`
	}

	if err := httpx.ReadJSON(w, r, &req); err != nil || len(req.IDs) > 1000 {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "ids: up to 1000")
		return
	}

	profiles, err := a.profiles(r.Context(), req.IDs)
	if err != nil {
		a.internal(w, r, err)
		return
	}

	out := make([]Profile, 0, len(profiles))

	for _, p := range profiles {
		out = append(out, p)
	}

	httpx.WriteJSON(w, http.StatusOK, map[string]any{"users": out})
}

func (a *API) followerIDs(w http.ResponseWriter, r *http.Request) {
	id, ok := httpx.PathID(r, "id")
	cursor, err := httpx.Cursor(r)
	if !ok || err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid id or cursor")
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))

	if limit <= 0 || limit > maxIDPage {
		limit = maxIDPage
	}
	ids, err := a.q.ListFollowers(r.Context(), db.ListFollowersParams{
		FolloweeID: int64(id),
		Before:     before(cursor),
		Limit:      int32(limit),
	})

	if err != nil {
		a.internal(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"ids": toIDs(ids), "next_cursor": nextCursor(ids, limit)})
}

func (a *API) profiles(ctx context.Context, ids []snowflake.ID) (map[snowflake.ID]Profile, error) {
	out := make(map[snowflake.ID]Profile, len(ids))

	if len(ids) == 0 {
		return out, nil
	}

	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = cacheKey(id)
	}

	cached, err := a.rdb.MGet(ctx, keys...).Result()
	if err != nil {
		a.log.WarnContext(ctx, "profile cache read failed", "err", err)
		cached = make([]any, len(ids))
	}

	var missing []int64
	for i, v := range cached {
		s, ok := v.(string)
		var p Profile
		if !ok || json.Unmarshal([]byte(s), &p) != nil {
			missing = append(missing, int64(ids[i]))
			continue
		}
		out[p.ID] = p
	}

	if len(missing) == 0 {
		return out, nil
	}

	rows, err := a.q.GetProfiles(ctx, missing)
	if err != nil {
		return nil, err
	}

	pipe := a.rdb.Pipeline()

	for _, row := range rows {
		p := toProfile(row)
		out[p.ID] = p
		b, _ := json.Marshal(p)
		pipe.Set(ctx, cacheKey(p.ID), b, profileTTL)
	}

	if _, err := pipe.Exec(ctx); err != nil {
		a.log.WarnContext(ctx, "profile cache write failed", "err", err)
	}
	return out, nil
}

func (a *API) invalidate(ctx context.Context, ids ...snowflake.ID) {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = cacheKey(id)
	}
	if err := a.rdb.Del(ctx, keys...).Err(); err != nil {
		a.log.WarnContext(ctx, "profile cache invalidate failed", "err", err)
	}
}

func (a *API) internal(w http.ResponseWriter, r *http.Request, err error) {
	a.log.ErrorContext(r.Context(), "request failed", "err", err)
	httpx.WriteError(w, http.StatusInternalServerError, "internal", "internal error")
}

func cacheKey(id snowflake.ID) string { return "user:" + id.String() }

func before(cursor snowflake.ID) int64 {
	if cursor == 0 {
		return 1<<63 - 1
	}
	return int64(cursor)
}

func nextCursor(ids []int64, limit int) *snowflake.ID {
	if len(ids) < limit {
		return nil
	}
	c := snowflake.ID(ids[len(ids)-1])
	return &c
}

func toIDs(in []int64) []snowflake.ID {
	out := make([]snowflake.ID, len(in))
	for i, v := range in {
		out[i] = snowflake.ID(v)
	}
	return out
}
