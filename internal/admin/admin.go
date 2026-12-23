// Package admin is the private API used to configure sources and destinations, inspect
// events and replay deliveries. It also serves health checks, metrics and profiles.
package admin

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/pprof"
	"net/url"
	"strconv"
	"strings"
	"uuid"

	"github.com/Ranieeery/webhook-gateway/internal/config"
	"github.com/Ranieeery/webhook-gateway/internal/metrics"
	"github.com/Ranieeery/webhook-gateway/internal/provider"
	"github.com/Ranieeery/webhook-gateway/internal/secretbox"
	"github.com/Ranieeery/webhook-gateway/internal/stdwebhook"
	"github.com/Ranieeery/webhook-gateway/internal/store"
)

type api struct {
	store *store.Store
	box   *secretbox.Box
}

func New(s *store.Store, box *secretbox.Box, token string) http.Handler {
	a := api{store: s, box: box}

	private := http.NewServeMux()
	private.HandleFunc("POST /v1/sources", handle(http.StatusCreated, a.createSource))
	private.HandleFunc("GET /v1/sources", handle(http.StatusOK, a.listSources))
	private.HandleFunc("POST /v1/destinations", handle(http.StatusCreated, a.createDestination))
	private.HandleFunc("GET /v1/destinations", handle(http.StatusOK, a.listDestinations))
	private.HandleFunc("PATCH /v1/destinations/{id}", handle(http.StatusOK, a.updateDestination))
	private.HandleFunc("POST /v1/destinations/{id}/replay-dead", handle(http.StatusAccepted, a.replayDead))
	private.HandleFunc("GET /v1/events", handle(http.StatusOK, a.listEvents))
	private.HandleFunc("GET /v1/events/{id}", handle(http.StatusOK, a.getEvent))
	private.HandleFunc("POST /v1/deliveries/{id}/replay", handle(http.StatusAccepted, a.replay))
	private.HandleFunc("GET /debug/pprof/", pprof.Index)
	private.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	private.HandleFunc("GET /debug/pprof/trace", pprof.Trace)

	mux := http.NewServeMux()
	mux.Handle("/", authenticate(token, private))
	mux.Handle("GET /metrics", metrics.Handler())
	mux.HandleFunc("GET /healthz", func(http.ResponseWriter, *http.Request) {})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		if err := s.Ping(r.Context()); err != nil {
			http.Error(w, "database unavailable", http.StatusServiceUnavailable)
		}
	})
	return mux
}

func authenticate(token string, next http.Handler) http.Handler {
	want := sha256.Sum256([]byte("Bearer " + token))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got := sha256.Sum256([]byte(r.Header.Get("Authorization")))
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			reply(w, http.StatusUnauthorized, map[string]string{"error": "missing or invalid token"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

// invalid is an error whose message is meant for the API client.
type invalid string

func (e invalid) Error() string { return string(e) }

func handle(success int, f func(*http.Request) (any, error)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		v, err := f(r)
		msg, isInvalid := errors.AsType[invalid](err)
		switch {
		case err == nil:
			reply(w, success, v)
		case isInvalid:
			reply(w, http.StatusBadRequest, map[string]string{"error": string(msg)})
		case errors.Is(err, store.ErrNotFound):
			reply(w, http.StatusNotFound, map[string]string{"error": "not found"})
		default:
			slog.Error("admin request failed", "method", r.Method, "path", r.URL.Path, "error", err)
			reply(w, http.StatusInternalServerError, map[string]string{"error": "internal error"})
		}
	}
}

func (a api) createSource(r *http.Request) (any, error) {
	in := struct{ Name, Provider, Secret string }{Provider: provider.Standard}
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	if in.Name == "" {
		return nil, invalid("name is required")
	}
	if in.Provider == provider.Standard && in.Secret == "" {
		in.Secret = stdwebhook.NewSecret()
	}
	if err := provider.ValidateSecret(in.Provider, in.Secret); err != nil {
		return nil, invalid(err.Error())
	}
	src := store.Source{Name: in.Name, Provider: in.Provider, Secret: a.box.Seal(in.Secret)}
	if err := a.store.CreateSource(r.Context(), &src); err != nil {
		return nil, err
	}
	return struct {
		store.Source
		Secret string `json:"secret"` // shown only here
		Path   string `json:"path"`
	}{src, in.Secret, "/in/" + src.ID.String()}, nil
}

func (a api) listSources(r *http.Request) (any, error) { return a.store.Sources(r.Context()) }

func (a api) createDestination(r *http.Request) (any, error) {
	in := struct {
		SourceID       uuid.UUID `json:"source_id"`
		URL            string    `json:"url"`
		TimeoutMS      int       `json:"timeout_ms"`
		MaxAttempts    int       `json:"max_attempts"`
		MaxConcurrency int       `json:"max_concurrency"`
	}{TimeoutMS: 10_000, MaxAttempts: 28, MaxConcurrency: 32} // 28 attempts take about 3 days
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	if u, err := url.Parse(in.URL); err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") {
		return nil, invalid("url must be an absolute http or https URL without credentials")
	}
	if limit := int(config.MaxDeliveryTimeout.Milliseconds()); in.TimeoutMS < 100 || in.TimeoutMS > limit {
		return nil, invalid(fmt.Sprintf("timeout_ms must be between 100 and %d", limit))
	}
	if in.MaxAttempts < 1 || in.MaxAttempts > 50 {
		return nil, invalid("max_attempts must be between 1 and 50")
	}
	if in.MaxConcurrency < 1 || in.MaxConcurrency > 1000 {
		return nil, invalid("max_concurrency must be between 1 and 1000")
	}
	secret := stdwebhook.NewSecret()
	d := store.Destination{
		SourceID: in.SourceID, URL: in.URL, Secret: a.box.Seal(secret), Enabled: true,
		TimeoutMS: in.TimeoutMS, MaxAttempts: in.MaxAttempts, MaxConcurrency: in.MaxConcurrency,
	}
	err := a.store.CreateDestination(r.Context(), &d)
	if errors.Is(err, store.ErrNotFound) {
		return nil, invalid("source_id does not exist")
	}
	if err != nil {
		return nil, err
	}
	return struct {
		store.Destination
		Secret string `json:"secret"` // shown only here
	}{d, secret}, nil
}

func (a api) listDestinations(r *http.Request) (any, error) { return a.store.Destinations(r.Context()) }

func (a api) updateDestination(r *http.Request) (any, error) {
	id, err := pathID(r)
	if err != nil {
		return nil, err
	}
	var in struct {
		Enabled *bool `json:"enabled"`
	}
	if err := decode(r, &in); err != nil {
		return nil, err
	}
	if in.Enabled == nil {
		return nil, invalid("enabled is required")
	}
	return a.store.SetDestinationEnabled(r.Context(), id, *in.Enabled)
}

func (a api) replayDead(r *http.Request) (any, error) {
	id, err := pathID(r)
	if err != nil {
		return nil, err
	}
	n, err := a.store.ReplayDead(r.Context(), id)
	return map[string]int64{"replayed": n}, err
}

func (a api) replay(r *http.Request) (any, error) {
	id, err := pathID(r)
	if err != nil {
		return nil, err
	}
	return map[string]int{"replayed": 1}, a.store.Replay(r.Context(), id)
}

func (a api) listEvents(r *http.Request) (any, error) {
	q := r.URL.Query()
	f := store.EventFilter{Limit: 50}
	if v := q.Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 200 {
			return nil, invalid("limit must be between 1 and 200")
		}
		f.Limit = n
	}
	if v := q.Get("status"); v != "" {
		if v != "pending" && v != "delivered" && v != "dead" {
			return nil, invalid("status must be pending, delivered or dead")
		}
		f.Status = &v
	}
	for name, target := range map[string]**uuid.UUID{"source_id": &f.SourceID, "before": &f.Before} {
		if v := q.Get(name); v != "" {
			id, err := uuid.Parse(v)
			if err != nil {
				return nil, invalid(name + " must be a UUID")
			}
			*target = &id
		}
	}
	return a.store.Events(r.Context(), f)
}

func (a api) getEvent(r *http.Request) (any, error) {
	id, err := pathID(r)
	if err != nil {
		return nil, err
	}
	return a.store.Event(r.Context(), id)
}

func pathID(r *http.Request) (uuid.UUID, error) {
	id, err := uuid.Parse(r.PathValue("id"))
	if err != nil {
		return id, store.ErrNotFound
	}
	return id, nil
}

func decode(r *http.Request, v any) error {
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return invalid("invalid JSON: " + strings.TrimPrefix(err.Error(), "json: "))
	}
	return nil
}

func reply(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}
