package api

import (
	"errors"
	"log/slog"
	"net/http"

	"github.com/luke-h1/chirp/pkg/authjwt"
	"github.com/luke-h1/chirp/pkg/httpx"
	"github.com/luke-h1/chirp/pkg/metrics"
	"github.com/luke-h1/chirp/services/auth/internal/service"
)

type API struct {
	svc       *service.Service
	publicKey string
	log       *slog.Logger
}

func New(svc *service.Service, signer *authjwt.Signer, log *slog.Logger) *API {
	return &API{
		svc:       svc,
		publicKey: authjwt.EncodePublicKey(signer.PublicKey()),
		log:       log,
	}
}

func (a *API) Register(mux *http.ServeMux) {
	mux.HandleFunc("POST /v1/signup", a.signup)
	mux.HandleFunc("POST /v1/login", a.login)
	mux.HandleFunc("POST /v1/refresh", a.refresh)
	mux.HandleFunc("POST /v1/logout", a.logout)
	mux.HandleFunc("GET /v1/keys", a.keys)
}

type credentialsRequest struct {
	Handle   string `json:"handle"`
	Password string `json:"password"`
}

type refreshRequest struct {
	RefreshToken string `json:"refresh_token"`
}

func (a *API) signup(w http.ResponseWriter, r *http.Request) {
	var req credentialsRequest

	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}

	tokens, err := a.svc.Signup(r.Context(), req.Handle, req.Password)
	metrics.Event("signup", err)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusCreated, tokens)
}

func (a *API) login(w http.ResponseWriter, r *http.Request) {
	var req credentialsRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	tokens, err := a.svc.Login(r.Context(), req.Handle, req.Password)
	metrics.Event("login", err)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, tokens)
}

func (a *API) refresh(w http.ResponseWriter, r *http.Request) {
	var req refreshRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	tokens, err := a.svc.Refresh(r.Context(), req.RefreshToken)
	metrics.Event("refresh", err)
	if err != nil {
		a.fail(w, r, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, tokens)
}

func (a *API) logout(w http.ResponseWriter, r *http.Request) {
	var req refreshRequest
	if err := httpx.ReadJSON(w, r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "bad_request", err.Error())
		return
	}
	if err := a.svc.Logout(r.Context(), req.RefreshToken); err != nil {
		a.fail(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (a *API) keys(w http.ResponseWriter, _ *http.Request) {
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"alg": "EdDSA", "public_key": a.publicKey})
}

func (a *API) fail(w http.ResponseWriter, r *http.Request, err error) {
	var ve service.ValidationError
	switch {
	case errors.As(err, &ve):
		httpx.WriteError(w, http.StatusBadRequest, "invalid", ve.Msg)

	case errors.Is(err, service.ErrHandleTaken):
		httpx.WriteError(w, http.StatusConflict, "handle_taken", err.Error())

	case errors.Is(err, service.ErrInvalidCredentials):
		httpx.WriteError(w, http.StatusUnauthorized, "invalid_credentials", err.Error())

	case errors.Is(err, service.ErrRefreshReused):
		a.log.WarnContext(r.Context(), "refresh token reuse detected, family revoked")
		httpx.WriteError(w, http.StatusUnauthorized, "refresh_reused", err.Error())

	case errors.Is(err, service.ErrInvalidRefresh):
		httpx.WriteError(w, http.StatusUnauthorized, "invalid_refresh", err.Error())

	default:
		a.log.ErrorContext(r.Context(), "request failed", "err", err)
		httpx.WriteError(w, http.StatusInternalServerError, "internal", "internal error")
	}
}
