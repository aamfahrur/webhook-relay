// Package httpapi serves the dashboard, and the webhook ingest URL and admin API
// described in api/openapi.yaml.
package httpapi

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/aamfahrur/webhook-relay/internal/metrics"
	"github.com/aamfahrur/webhook-relay/internal/store"
)

const maxBody = 1 << 20

type Store interface {
	Ping(ctx context.Context) error
	CreateEndpoint(ctx context.Context, name, targetURL string) (store.Endpoint, error)
	ListEndpoints(ctx context.Context) ([]store.Endpoint, error)
	Enqueue(ctx context.Context, endpointID string, p store.Payload) (string, error)
	ListEvents(ctx context.Context, status string, limit int) ([]store.Event, error)
	GetEvent(ctx context.Context, id string) (store.Event, error)
	Replay(ctx context.Context, id string) (store.Event, error)
	ReplayFailed(ctx context.Context, endpointID string) (int64, error)
	Stats(ctx context.Context) (store.Stats, error)
}

type api struct {
	store     Store
	log       *slog.Logger
	metrics   *metrics.Metrics
	tokenHash [32]byte
	onEnqueue func()
}

// New builds the handler. onEnqueue runs when events become due and must not block.
func New(s Store, log *slog.Logger, m *metrics.Metrics, adminToken string, onEnqueue func()) http.Handler {
	a := &api{store: s, log: log, metrics: m, tokenHash: sha256.Sum256([]byte(adminToken)), onEnqueue: onEnqueue}
	mux := http.NewServeMux()
	ui := dashboard()
	mux.Handle("GET /{$}", ui)
	mux.Handle("GET /assets/", ui)
	mux.HandleFunc("GET /healthz", a.health)
	mux.HandleFunc("POST /in/{id}", a.ingest)
	mux.HandleFunc("POST /v1/endpoints", a.admin(a.createEndpoint))
	mux.HandleFunc("GET /v1/endpoints", a.admin(a.listEndpoints))
	mux.HandleFunc("POST /v1/endpoints/{id}/replay-failed", a.admin(a.replayFailed))
	mux.HandleFunc("GET /v1/stats", a.admin(a.stats))
	mux.HandleFunc("GET /v1/events", a.admin(a.listEvents))
	mux.HandleFunc("GET /v1/events/{id}", a.admin(a.getEvent))
	mux.HandleFunc("POST /v1/events/{id}/replay", a.admin(a.replayEvent))
	return mux
}

func (a *api) admin(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		// Comparing hashes keeps the check constant-time for any token length.
		got := sha256.Sum256([]byte(token))
		if !ok || subtle.ConstantTimeCompare(got[:], a.tokenHash[:]) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, "missing or invalid admin token")
			return
		}
		next(w, r)
	}
}

func (a *api) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := a.store.Ping(ctx); err != nil {
		a.log.Error("health check failed", "error", err)
		writeError(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (a *api) ingest(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validID(id) {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
		writeError(w, http.StatusRequestEntityTooLarge, "body exceeds 1 MiB")
		return
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, "could not read body")
		return
	}
	eventID, err := a.store.Enqueue(r.Context(), id, store.Payload{
		Headers:  forwardable(r.Header),
		RawQuery: strings.ToValidUTF8(r.URL.RawQuery, ""),
		Body:     body,
	})
	if err != nil {
		a.fail(w, err, "endpoint not found")
		return
	}
	a.metrics.EventReceived()
	a.onEnqueue()
	writeJSON(w, http.StatusAccepted, map[string]string{"id": eventID})
}

// forwardable drops headers that describe the connection to us rather than the
// webhook. Everything else, signatures included, goes through.
func forwardable(h http.Header) http.Header {
	out := h.Clone()
	for _, line := range h.Values("Connection") {
		for name := range strings.SplitSeq(line, ",") {
			out.Del(strings.TrimSpace(name))
		}
	}
	for _, name := range []string{
		"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Proxy-Connection",
		"Te", "Trailer", "Transfer-Encoding", "Upgrade", "Content-Length", "Accept-Encoding", "Expect",
	} {
		out.Del(name)
	}
	return out
}

type endpointJSON struct {
	ID         string    `json:"id"`
	Name       string    `json:"name"`
	TargetURL  string    `json:"target_url"`
	IngestPath string    `json:"ingest_path"`
	CreatedAt  time.Time `json:"created_at"`
}

func toEndpointJSON(e store.Endpoint) endpointJSON {
	return endpointJSON{e.ID, e.Name, e.TargetURL, "/in/" + e.ID, e.CreatedAt}
}

func (a *api) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Name      string `json:"name"`
		TargetURL string `json:"target_url"`
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 64<<10))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&in); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return
	}
	in.Name = strings.TrimSpace(in.Name)
	if n := utf8.RuneCountInString(in.Name); n < 1 || n > 100 || strings.ContainsRune(in.Name, 0) {
		writeError(w, http.StatusBadRequest, "name must be 1 to 100 characters")
		return
	}
	u, err := url.Parse(in.TargetURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" {
		writeError(w, http.StatusBadRequest, "target_url must be an absolute http or https URL")
		return
	}
	e, err := a.store.CreateEndpoint(r.Context(), in.Name, u.String())
	if err != nil {
		a.fail(w, err, "")
		return
	}
	writeJSON(w, http.StatusCreated, toEndpointJSON(e))
}

func (a *api) listEndpoints(w http.ResponseWriter, r *http.Request) {
	list, err := a.store.ListEndpoints(r.Context())
	if err != nil {
		a.fail(w, err, "")
		return
	}
	out := make([]endpointJSON, 0, len(list))
	for _, e := range list {
		out = append(out, toEndpointJSON(e))
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *api) stats(w http.ResponseWriter, r *http.Request) {
	st, err := a.store.Stats(r.Context())
	if err != nil {
		a.fail(w, err, "")
		return
	}
	writeJSON(w, http.StatusOK, st)
}

type eventJSON struct {
	ID         string     `json:"id"`
	EndpointID string     `json:"endpoint_id"`
	Status     string     `json:"status"`
	Attempts   int        `json:"attempts"`
	LastStatus *int       `json:"last_status,omitempty"`
	LastError  *string    `json:"last_error,omitempty"`
	ReceivedAt time.Time  `json:"received_at"`
	NextAt     *time.Time `json:"next_attempt_at,omitempty"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
}

func toEventJSON(e store.Event) eventJSON {
	out := eventJSON{
		ID: e.ID, EndpointID: e.EndpointID, Status: e.Status, Attempts: e.Attempts,
		LastStatus: e.LastStatus, LastError: e.LastError, ReceivedAt: e.ReceivedAt, FinishedAt: e.FinishedAt,
	}
	if e.Status == "pending" {
		out.NextAt = &e.DueAt
	}
	return out
}

func (a *api) listEvents(w http.ResponseWriter, r *http.Request) {
	limit := 50
	if v := r.URL.Query().Get("limit"); v != "" {
		var err error
		if limit, err = strconv.Atoi(v); err != nil || limit < 1 || limit > 200 {
			writeError(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return
		}
	}
	status := r.URL.Query().Get("status")
	switch status {
	case "", "pending", "delivering", "delivered", "failed":
	default:
		writeError(w, http.StatusBadRequest, "status must be pending, delivering, delivered or failed")
		return
	}
	list, err := a.store.ListEvents(r.Context(), status, limit)
	if err != nil {
		a.fail(w, err, "")
		return
	}
	out := make([]eventJSON, 0, len(list))
	for _, e := range list {
		out = append(out, toEventJSON(e))
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *api) getEvent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validID(id) {
		writeError(w, http.StatusNotFound, "event not found")
		return
	}
	e, err := a.store.GetEvent(r.Context(), id)
	if err != nil {
		a.fail(w, err, "event not found")
		return
	}
	writeJSON(w, http.StatusOK, toEventJSON(e))
}

func (a *api) replayEvent(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validID(id) {
		writeError(w, http.StatusNotFound, "event not found")
		return
	}
	e, err := a.store.Replay(r.Context(), id)
	if errors.Is(err, store.ErrInFlight) {
		writeError(w, http.StatusConflict, "event is being delivered, try again shortly")
		return
	}
	if err != nil {
		a.fail(w, err, "event not found")
		return
	}
	a.onEnqueue()
	writeJSON(w, http.StatusAccepted, toEventJSON(e))
}

func (a *api) replayFailed(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("id")
	if !validID(id) {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	n, err := a.store.ReplayFailed(r.Context(), id)
	if err != nil {
		a.fail(w, err, "endpoint not found")
		return
	}
	a.onEnqueue()
	writeJSON(w, http.StatusAccepted, map[string]int64{"replayed": n})
}

// validID filters out bytes PostgreSQL rejects in text, such as NUL.
func validID(id string) bool {
	return !strings.ContainsFunc(id, func(c rune) bool {
		return c != '_' && (c < '0' || c > '9') && (c < 'A' || c > 'Z') && (c < 'a' || c > 'z')
	})
}

func (a *api) fail(w http.ResponseWriter, err error, notFound string) {
	if errors.Is(err, store.ErrNotFound) {
		writeError(w, http.StatusNotFound, notFound)
		return
	}
	a.log.Error("request failed", "error", err)
	writeError(w, http.StatusInternalServerError, "internal error")
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v) // the client is gone if this fails
}
