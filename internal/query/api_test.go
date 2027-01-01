package query

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/csjony/pulsewire/internal/auth"
	"github.com/csjony/pulsewire/internal/store"
)

type fakeReader struct {
	gotTenant, gotType string
	gotInterval        time.Duration
	err                error
}

func (f *fakeReader) Counts(_ context.Context, tenant, eventType string, from, _ time.Time, interval time.Duration) ([]store.Bucket, error) {
	f.gotTenant, f.gotType, f.gotInterval = tenant, eventType, interval
	return []store.Bucket{{Start: from, Count: 7}}, f.err
}

func (f *fakeReader) TopTypes(_ context.Context, tenant string, _, _ time.Time, limit int) ([]store.TypeCount, error) {
	f.gotTenant = tenant
	return []store.TypeCount{{Type: "page.viewed", Count: uint64(limit)}}, f.err
}

func newAPI(t *testing.T, r Reader) http.Handler {
	t.Helper()
	keys, err := auth.ParseKeys("acme=" + auth.HashKey("key-acme"))
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)
	return (&API{Reader: r, Keys: keys, Now: func() time.Time { return now }}).Handler()
}

func get(h http.Handler, path, key string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodGet, path, nil)
	if key != "" {
		req.Header.Set(auth.Header, key)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestCountsUsesTenantFromKey(t *testing.T) {
	r := &fakeReader{}
	rec := get(newAPI(t, r), "/v1/counts?type=page.viewed&interval=5m", "key-acme")
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	if r.gotTenant != "acme" || r.gotType != "page.viewed" || r.gotInterval != 5*time.Minute {
		t.Fatalf("reader got %q %q %v", r.gotTenant, r.gotType, r.gotInterval)
	}
	var body struct {
		Buckets []store.Bucket `json:"buckets"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || len(body.Buckets) != 1 || body.Buckets[0].Count != 7 {
		t.Fatalf("body = %s", rec.Body)
	}
}

func TestBadRequests(t *testing.T) {
	h := newAPI(t, &fakeReader{})
	cases := map[string]int{
		"/v1/counts":                                       http.StatusUnauthorized,
		"/v1/counts?interval=7m":                           http.StatusBadRequest,
		"/v1/counts?from=yesterday":                        http.StatusBadRequest,
		"/v1/counts?from=2026-12-02T00:00:00Z":             http.StatusBadRequest,
		"/v1/counts?from=2026-01-01T00:00:00Z":             http.StatusBadRequest,
		"/v1/counts?interval=1m&from=2026-11-20T00:00:00Z": http.StatusBadRequest,
		"/v1/top-types?limit=0":                            http.StatusBadRequest,
	}
	for path, want := range cases {
		key := "key-acme"
		if want == http.StatusUnauthorized {
			key = ""
		}
		if rec := get(h, path, key); rec.Code != want {
			t.Errorf("%s: status %d, want %d (%s)", path, rec.Code, want, rec.Body)
		}
	}
}

func TestStoreErrorIsBadGateway(t *testing.T) {
	rec := get(newAPI(t, &fakeReader{err: errors.New("down")}), "/v1/top-types", "key-acme")
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status %d", rec.Code)
	}
}

func TestTheWindowCoversWholeMinutesAndSaysSo(t *testing.T) {
	rec := get(newAPI(t, &fakeReader{}), "/v1/counts?from=2026-12-01T10:00:30Z&to=2026-12-01T11:10:30Z", "key-acme")
	var body struct{ From, To time.Time }
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if got := body.From.Format("15:04:05") + " " + body.To.Format("15:04:05"); got != "10:00:00 11:11:00" {
		t.Fatalf("window = %s", got)
	}
}
