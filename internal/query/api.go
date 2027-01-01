// Package query serves read-only analytics over HTTP.
package query

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/store"
)

// Reader is what the API needs from storage.
type Reader interface {
	Counts(ctx context.Context, tenant, eventType string, from, to time.Time, interval time.Duration) ([]store.Bucket, error)
	TopTypes(ctx context.Context, tenant string, from, to time.Time, limit int) ([]store.TypeCount, error)
}

// MaxRange caps how much time one request may cover.
const MaxRange = 31 * 24 * time.Hour

// API is the HTTP handler. Callers send the same API key as for ingest and
// can only read their own tenant.
type API struct {
	Reader Reader
	Keys   *auth.Keys
	Now    func() time.Time
}

// Handler returns the routes.
func (a *API) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/counts", a.withTenant(a.counts))
	mux.HandleFunc("GET /v1/top-types", a.withTenant(a.topTypes))
	return mux
}

type handler func(w http.ResponseWriter, r *http.Request, tenant string)

func (a *API) withTenant(h handler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tenant, ok := a.Keys.Tenant(r.Header.Get(auth.Header))
		if !ok {
			writeError(w, http.StatusUnauthorized, "missing or unknown "+auth.Header)
			return
		}
		h(w, r, tenant)
	}
}

func (a *API) window(r *http.Request) (time.Time, time.Time, string) {
	now := a.Now().UTC()
	to, from := now, now.Add(-24*time.Hour)
	q := r.URL.Query()
	var err error
	if v := q.Get("to"); v != "" {
		if to, err = time.Parse(time.RFC3339, v); err != nil {
			return from, to, "to must be RFC 3339"
		}
	}
	if v := q.Get("from"); v != "" {
		if from, err = time.Parse(time.RFC3339, v); err != nil {
			return from, to, "from must be RFC 3339"
		}
	}
	if !from.Before(to) {
		return from, to, "from must be before to"
	}
	if to.Sub(from) > MaxRange {
		return from, to, "range is longer than 31 days"
	}
	// Counts are kept per minute, so the window covers whole minutes, and the
	// answer says which.
	from = from.UTC().Truncate(time.Minute)
	if t := to.UTC().Truncate(time.Minute); t.Equal(to) {
		to = t
	} else {
		to = t.Add(time.Minute)
	}
	return from, to, ""
}

func (a *API) counts(w http.ResponseWriter, r *http.Request, tenant string) {
	from, to, msg := a.window(r)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	interval := time.Hour
	if v := r.URL.Query().Get("interval"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || !store.ValidInterval(d) {
			writeError(w, http.StatusBadRequest, "interval must be one of 1m, 5m, 15m, 1h, 24h")
			return
		}
		interval = d
	}
	if to.Sub(from)/interval > 2000 {
		writeError(w, http.StatusBadRequest, "too many buckets; use a larger interval")
		return
	}
	eventType := r.URL.Query().Get("type")
	buckets, err := a.Reader.Counts(r.Context(), tenant, eventType, from, to, interval)
	if err != nil {
		slog.ErrorContext(r.Context(), "counts query", "err", err)
		writeError(w, http.StatusBadGateway, "analytics store unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tenant": tenant, "type": eventType, "from": from, "to": to,
		"interval": interval.String(), "buckets": buckets,
	})
}

func (a *API) topTypes(w http.ResponseWriter, r *http.Request, tenant string) {
	from, to, msg := a.window(r)
	if msg != "" {
		writeError(w, http.StatusBadRequest, msg)
		return
	}
	limit := 10
	if v := r.URL.Query().Get("limit"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n < 1 || n > 100 {
			writeError(w, http.StatusBadRequest, "limit must be 1 to 100")
			return
		}
		limit = n
	}
	types, err := a.Reader.TopTypes(r.Context(), tenant, from, to, limit)
	if err != nil {
		slog.ErrorContext(r.Context(), "top types query", "err", err)
		writeError(w, http.StatusBadGateway, "analytics store unavailable")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"tenant": tenant, "from": from, "to": to, "types": types})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
