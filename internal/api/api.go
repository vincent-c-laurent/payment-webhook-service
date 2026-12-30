// Package api is the HTTP side of the service.
package api

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync/atomic"
	"time"

	"webhook-service/internal/store"
	"webhook-service/internal/webhook"
)

type Server struct {
	DB         *store.Store
	Log        *slog.Logger
	Secrets    []string
	Tolerance  time.Duration
	AdminToken string // empty: the dead-letter routes are off
	Wake       func()
	Stopping   atomic.Bool
}

const maxBody = 1 << 20

func (s *Server) Handler() http.Handler {
	m := http.NewServeMux()
	m.HandleFunc("POST /webhooks/payments", s.receive)
	m.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { reply(w, 200, "status", "ok") })
	m.HandleFunc("GET /readyz", s.ready)
	m.HandleFunc("GET /dead-letters", s.admin(s.listDead))
	m.HandleFunc("POST /dead-letters/{id}/requeue", s.admin(s.requeue))
	return m
}

func (s *Server) receive(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		var tooBig *http.MaxBytesError
		if errors.As(err, &tooBig) {
			reply(w, 413, "error", "body is larger than 1 MB")
			return
		}
		reply(w, 400, "error", "body could not be read")
		return
	}
	if err := webhook.Verify(r.Header.Get("Stripe-Signature"), body, s.Secrets, s.Tolerance, time.Now()); err != nil {
		s.Log.Warn("delivery refused", "reason", err.Error(), "remote", r.RemoteAddr)
		reply(w, 401, "error", err.Error())
		return
	}
	e, err := webhook.ParseEnvelope(body)
	if err != nil {
		s.Log.Warn("signed delivery is not an event", "error", err)
		reply(w, 400, "error", err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	first, err := s.DB.Receive(ctx, e.ID, e.Type, body)
	if err != nil {
		// Not stored, so do not say 200: the provider must send it again.
		s.Log.Error("event not stored", "event_id", e.ID, "error", err)
		reply(w, 503, "error", "event could not be stored, send it again")
		return
	}
	result := "duplicate"
	if first {
		result = "accepted"
		s.Wake()
	}
	s.Log.Info("delivery stored", "event_id", e.ID, "type", e.Type, "result", result)
	reply(w, 200, "result", result)
}

func (s *Server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if s.Stopping.Load() {
		reply(w, 503, "status", "stopping")
	} else if err := s.DB.Ping(ctx); err != nil {
		reply(w, 503, "status", "database does not answer")
	} else {
		reply(w, 200, "status", "ready")
	}
}

func (s *Server) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if s.AdminToken == "" || !ok || subtle.ConstantTimeCompare([]byte(token), []byte(s.AdminToken)) != 1 {
			reply(w, 401, "error", "admin token is missing or wrong")
			return
		}
		next(w, r)
	}
}

func (s *Server) listDead(w http.ResponseWriter, r *http.Request) {
	list, err := s.DB.DeadLetters(r.Context(), 200)
	if err != nil {
		s.Log.Error("dead-letter list failed", "error", err)
		reply(w, 500, "error", "list could not be read")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]any{"dead_letters": list})
}

func (s *Server) requeue(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	switch err := s.DB.Requeue(r.Context(), id); {
	case errors.Is(err, store.ErrNotDead):
		reply(w, 404, "error", err.Error())
	case err != nil:
		s.Log.Error("requeue failed", "event_id", id, "error", err)
		reply(w, 500, "error", "event could not be requeued")
	default:
		s.Log.Info("event requeued", "event_id", id)
		s.Wake()
		reply(w, 200, "result", "requeued")
	}
}

func reply(w http.ResponseWriter, code int, key, value string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(map[string]string{key: value})
}
