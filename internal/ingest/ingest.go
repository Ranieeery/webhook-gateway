// Package ingest is the public endpoint that receives webhooks from the providers.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"
	"uuid"

	"github.com/Ranieeery/webhook-gateway/internal/metrics"
	"github.com/Ranieeery/webhook-gateway/internal/provider"
	"github.com/Ranieeery/webhook-gateway/internal/secretbox"
	"github.com/Ranieeery/webhook-gateway/internal/store"
)

const (
	sourceTTL    = 10 * time.Second
	writeTimeout = 5 * time.Second
)

type Handler struct {
	store   *store.Store
	box     *secretbox.Box
	maxBody int64
	sources sync.Map // uuid.UUID -> cachedSource; only existing sources are cached
}

type cachedSource struct {
	provider, secret string
	expires          time.Time
}

func New(s *store.Store, box *secretbox.Box, maxBody int64) http.Handler {
	h := &Handler{store: s, box: box, maxBody: maxBody}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /in/{source}", h.receive)
	return mux
}

// receive answers 200 only after the event is committed. Any other status makes the
// provider send the webhook again. It is 200 rather than 202 because Asaas documents 200
// as the only success status on some pages.
func (h *Handler) receive(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	result := "error"
	defer func() {
		metrics.Ingested.WithLabelValues(result).Inc()
		metrics.IngestDuration.Observe(time.Since(start).Seconds())
	}()

	id, err := uuid.Parse(r.PathValue("source"))
	if err != nil {
		result = "unknown_source"
		reply(w, http.StatusNotFound, map[string]any{"error": "unknown source"})
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.maxBody))
	if err != nil {
		result = "bad_request"
		status := http.StatusBadRequest
		if _, tooLarge := errors.AsType[*http.MaxBytesError](err); tooLarge {
			status = http.StatusRequestEntityTooLarge
		}
		reply(w, status, map[string]any{"error": "could not read the body"})
		return
	}

	ctx, cancel := context.WithTimeout(r.Context(), writeTimeout)
	defer cancel()

	src, err := h.source(ctx, id)
	if errors.Is(err, store.ErrNotFound) {
		result = "unknown_source"
		reply(w, http.StatusNotFound, map[string]any{"error": "unknown source"})
		return
	}
	if err != nil {
		h.unavailable(w, id, err)
		return
	}

	externalID, err := provider.Verify(src.provider, src.secret, provider.Request{
		Header: r.Header, Query: r.URL.Query(), Body: body, Now: start,
	})
	if err != nil {
		result = "unauthenticated"
		slog.Warn("webhook rejected", "source", id, "reason", err)
		reply(w, http.StatusUnauthorized, map[string]any{"error": "invalid signature"})
		return
	}

	stored, err := h.store.InsertEvent(ctx, store.NewEvent{
		SourceID: id, ExternalID: externalID, ContentType: contentType(r), Body: body,
	})
	if err != nil {
		h.unavailable(w, id, err)
		return
	}
	result = "accepted"
	if stored.Duplicate {
		result = "duplicate"
	}
	reply(w, http.StatusOK, map[string]any{"event_id": stored.ID, "duplicate": stored.Duplicate})
}

func (h *Handler) unavailable(w http.ResponseWriter, source uuid.UUID, err error) {
	slog.Error("webhook not stored", "source", source, "error", err)
	reply(w, http.StatusServiceUnavailable, map[string]any{"error": "temporarily unavailable"})
}

func (h *Handler) source(ctx context.Context, id uuid.UUID) (cachedSource, error) {
	if v, ok := h.sources.Load(id); ok && time.Now().Before(v.(cachedSource).expires) {
		return v.(cachedSource), nil
	}
	src, err := h.store.Source(ctx, id)
	if err != nil {
		return cachedSource{}, err
	}
	secret, err := h.box.Open(src.Secret)
	if err != nil {
		return cachedSource{}, err
	}
	c := cachedSource{provider: src.Provider, secret: secret, expires: time.Now().Add(sourceTTL)}
	h.sources.Store(id, c)
	return c, nil
}

func contentType(r *http.Request) string {
	if ct := strings.ToValidUTF8(r.Header.Get("Content-Type"), ""); ct != "" {
		return ct
	}
	return "application/octet-stream"
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
