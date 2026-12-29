package timeline

import (
	"net/http"

	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/metrics"
)

func (s *Service) Register(mux *http.ServeMux) {
	mux.HandleFunc("GET /v1/timeline/home", s.home)
	mux.HandleFunc("GET /v1/timeline/users/{id}", s.user)
}

func (s *Service) home(w http.ResponseWriter, r *http.Request) {
	me, ok := authjwt.PrincipalFrom(r.Context())
	if !ok {
		httpx.WriteError(w, http.StatusUnauthorized, "unauthenticated", "missing identity")
		return
	}

	cursor, err := httpx.Cursor(r)
	if err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid cursor")
		return
	}
	page, err := s.Home(r.Context(), me.UserID, cursor, httpx.Limit(r))
	metrics.Event("home_timeline", err)
	s.write(w, r, page, err)
}

func (s *Service) user(w http.ResponseWriter, r *http.Request) {
	id, ok := httpx.PathID(r, "id")
	cursor, err := httpx.Cursor(r)
	if !ok || err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", "invalid id or cursor")
		return
	}
	page, err := s.User(r.Context(), id, cursor, httpx.Limit(r))
	metrics.Event("user_timeline", err)
	s.write(w, r, page, err)
}

func (s *Service) write(w http.ResponseWriter, r *http.Request, page Page, err error) {
	if err != nil {
		s.log.ErrorContext(r.Context(), "timeline read failed", "err", err)
		httpx.WriteError(w, http.StatusBadGateway, "upstream_unavailable", "timeline unavailable")
		return
	}
	httpx.WriteJSON(w, http.StatusOK, page)
}
