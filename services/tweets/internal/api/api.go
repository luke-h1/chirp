package api

import (
	"context"
	"errors"
	"log/slog"
	"net/http"

	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/metrics"
	"github.com/luke-h1/chirp/pkg/snowflake"
	"github.com/luke-h1/chirp/services/tweets/internal/tweets"
)

const maxBatch = 500

type API struct {
	svc *tweets.Service
	log *slog.Logger
}

func New(svc *tweets.Service, log *slog.Logger) *API {
	return &API{
		svc: svc,
		log: log,
	}
}

func (a *API) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/tweets", a.create)
	mux.HandleFunc("GET /v1/tweets/{id}", a.get)
	mux.HandleFunc("DELETE /v1/tweets/{id}", a.withTweet(a.svc.Delete, http.StatusNoContent))
	mux.HandleFunc("POST /v1/tweets/{id}/like", a.withTweet(a.svc.Like, http.StatusNoContent))
	mux.HandleFunc("DELETE /v1/tweets/{id}/like", a.withTweet(a.svc.Unlike, http.StatusNoContent))
	mux.HandleFunc("POST /v1/tweets/{id}/retweet", a.retweet)
	mux.HandleFunc("DELETE /v1/tweets/{id}/retweet", a.withTweet(a.svc.Unretweet, http.StatusNoContent))
	mux.HandleFunc("GET /v1/tweets/{id}/replies", a.replies)

	mux.HandleFunc("POST /internal/v1/tweets/batch", a.batch)
	mux.HandleFunc("GET /internal/v1/authors/{id}/tweet-ids", a.authorTweetIDs)
	mux.HandleFunc("POST /internal/v1/tweets/{id}/recount", a.recount)

}

func (a *API) create(w http.ResponseWriter, r *http.Request) {
	me, ok := a.me(w, r)
	if !ok {
		return
	}

	var req struct {
		Text      string        `json:"text"`
		ReplyToID *snowflake.ID `json:"reply_to_id"`
	}

	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	t, err := a.svc.Create(r.Context(), me, req.Text, req.ReplyToID)
	metrics.Event("tweet_create", err)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, t)
}

func (a *API) retweet(w http.ResponseWriter, r *http.Request) {
	me, ok := a.me(w, r)
	if !ok {
		return
	}

	id, ok := httpx.PathID(r, "id")
	if !ok {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid tweet id")
		return
	}

	t, err := a.svc.Retweet(r.Context(), me, id)
	metrics.Event("retweet", err)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, t)
}

func (a *API) get(w http.ResponseWriter, r *http.Request) {
	id, ok := httpx.PathID(r, "id")
	if !ok {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid tweet id")
		return
	}

	found, err := a.svc.Get(r.Context(), []snowflake.ID{id})
	if err != nil {
		a.fail(w, r, err)
		return
	}
	t, ok := found[id]
	if !ok {
		a.fail(w, r, tweets.ErrNotFound)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, t)
}

func (a *API) replies(w http.ResponseWriter, r *http.Request) {
	id, ok := httpx.PathID(r, "id")
	cursor, err := httpx.Cursor(r)
	if !ok || err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid id or cursor")
		return
	}
	limit := httpx.Limit(r)
	ids, err := a.svc.Replies(r.Context(), id, cursor, limit)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	found, err := a.svc.Get(r.Context(), ids)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"tweets":      ordered(ids, found),
		"next_cursor": next(ids, limit),
	})
}

func (a *API) batch(w http.ResponseWriter, r *http.Request) {
	var req struct {
		IDs []snowflake.ID `json:"ids"`
	}

	if err := httpx.ReadJSON(w, r, &req); err != nil || len(req.IDs) > maxBatch {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "ids: up to 500")
		return
	}

	found, err := a.svc.Get(r.Context(), req.IDs)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"tweets": ordered(req.IDs, found),
	})
}

func (a *API) authorTweetIDs(w http.ResponseWriter, r *http.Request) {
	id, ok := httpx.PathID(r, "id")
	cursor, err := httpx.Cursor(r)
	if !ok || err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid id or cursor")
		return
	}

	limit := httpx.Limit(r)
	ids, err := a.svc.AuthorTweetIDs(r.Context(), id, cursor, limit)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"ids":         ids,
		"next_cursor": next(ids, limit),
	})
}

func (a *API) recount(w http.ResponseWriter, r *http.Request) {
	id, ok := httpx.PathID(r, "id")
	if !ok {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid tweet id")
		return
	}

	if err := a.svc.Recount(r.Context(), id); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) withTweet(fn func(ctx context.Context, user, id snowflake.ID) error, status int) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		me, ok := a.me(w, r)
		if !ok {
			return
		}
		id, ok := httpx.PathID(r, "id")
		if !ok {
			httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid tweet id")
			return
		}

		err := fn(r.Context(), me, id)
		metrics.Event(tweetEvent(r), err)
		if err != nil {
			a.fail(w, r, err)
			return
		}
		w.WriteHeader(status)
	}
}

func tweetEvent(r *http.Request) string {
	switch r.Pattern {
	case "DELETE /v1/tweets/{id}":
		return "tweet_delete"
	case "POST /v1/tweets/{id}/like":
		return "like"
	case "DELETE /v1/tweets/{id}/like":
		return "unlike"
	case "DELETE /v1/tweets/{id}/retweet":
		return "unretweet"
	default:
		return "tweet_write"
	}
}

func (a *API) me(w http.ResponseWriter, r *http.Request) (snowflake.ID, bool) {
	p, ok := authjwt.PrincipalFrom(r.Context())
	if !ok {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", "missing identity")
	}
	return p.UserID, ok
}

func (a *API) fail(w http.ResponseWriter, r *http.Request, err error) {
	var ve tweets.ValidationError
	switch {
	case errors.As(err, &ve):
		httpx.WriteError(w, http.StatusBadRequest, "invalid", ve.Msg)

	case errors.Is(err, tweets.ErrNotFound), errors.Is(err, tweets.ErrRetweetNotFound):
		httpx.WriteError(w, http.StatusNotFound, "not_found", err.Error())

	case errors.Is(err, tweets.ErrAlreadyRetweet):
		httpx.WriteError(w, http.StatusConflict, "already_retweeted", err.Error())

	default:
		a.log.ErrorContext(r.Context(), "request failed", "err", err)
		httpx.WriteError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}

func ordered(ids []snowflake.ID, found map[snowflake.ID]tweets.Tweet) []tweets.Tweet {
	out := make([]tweets.Tweet, 0, len(found))
	seen := make(map[snowflake.ID]bool, len(ids))

	for _, id := range ids {
		if t, ok := found[id]; ok && !seen[id] {
			seen[id] = true
			out = append(out, t)
		}
	}
	return out
}

func next(ids []snowflake.ID, limit int) *snowflake.ID {
	if len(ids) < limit || len(ids) == 0 {
		return nil
	}

	c := ids[len(ids)-1]
	return &c
}
