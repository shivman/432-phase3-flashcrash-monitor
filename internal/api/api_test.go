package api

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"flashcrash/internal/model"
	"flashcrash/internal/store"
)

type fakeDB struct {
	last store.AlertFilter
	err  error
}

func (f *fakeDB) Alerts(_ context.Context, af store.AlertFilter) ([]model.Alert, error) {
	f.last = af
	now := time.Now()
	return []model.Alert{
		{AlertID: "b", Symbol: "NVDA", RuleID: "pct_drop", Severity: model.Critical, AlertTS: now, LatencyMsIngestToAlert: 2},
		{AlertID: "a", Symbol: "NVDA", RuleID: "pct_drop", Severity: model.Warn, AlertTS: now.Add(-3 * time.Second), LatencyMsIngestToAlert: 1},
	}, f.err
}
func (f *fakeDB) Windows(context.Context, string, time.Time) ([]model.WindowStat, error) {
	return []model.WindowStat{{Symbol: "NVDA", WindowSeconds: 1}}, nil
}
func (f *fakeDB) Latency(context.Context, time.Time) ([]model.LatencyMetric, store.LatencySummary, error) {
	return nil, store.LatencySummary{Alerts: 2, P95IngestMs: 3}, nil
}
func (f *fakeDB) Venues(context.Context) ([]store.Venue, error) {
	return []store.Venue{{VenueCode: "XNAS"}}, nil
}
func (f *fakeDB) AgentNotes(context.Context, time.Time, string, string, int) ([]store.AgentNote, error) {
	return []store.AgentNote{{NoteID: "n1", Symbol: "NVDA", Label: "demo_simulated", FakeRisk: "none"}}, nil
}
func (f *fakeDB) Ping(context.Context) error { return f.err }

type fakeHot struct{ ch chan string }

func (h fakeHot) Ping(context.Context) error { return nil }
func (h fakeHot) Prices(context.Context) (map[string]map[string]string, error) {
	return map[string]map[string]string{"NVDA": {"price": "190.1"}}, nil
}
func (h fakeHot) Subscribe(context.Context) (<-chan string, func(), error) {
	return h.ch, func() {}, nil
}

func get(t *testing.T, h http.Handler, url string) (*httptest.ResponseRecorder, map[string]any) {
	t.Helper()
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, httptest.NewRequest("GET", url, nil))
	var body map[string]any
	json.Unmarshal(rr.Body.Bytes(), &body)
	return rr, body
}

func TestAlertsFilters(t *testing.T) {
	db := &fakeDB{}
	h := (&Server{DB: db, Hot: fakeHot{}}).Handler()
	rr, body := get(t, h, "/api/v1/alerts?symbol=nvda&severity=critical&rule=pct_drop&since=10m&limit=5")
	if rr.Code != 200 || body["count"].(float64) != 2 {
		t.Fatalf("code %d body %v", rr.Code, body)
	}
	if db.last.Symbol != "NVDA" || db.last.Severity != "critical" || db.last.Limit != 5 ||
		time.Since(db.last.Since) < 9*time.Minute || time.Since(db.last.Since) > 11*time.Minute {
		t.Fatalf("filter not passed through: %+v", db.last)
	}
	if rr, _ := get(t, h, "/api/v1/alerts?severity=panic"); rr.Code != 400 {
		t.Fatalf("bad severity accepted: %d", rr.Code)
	}
	if rr, _ := get(t, h, "/api/v1/alerts?since=yesterday"); rr.Code != 400 {
		t.Fatalf("bad since accepted: %d", rr.Code)
	}
}

func TestEndpoints(t *testing.T) {
	h := (&Server{DB: &fakeDB{}, Hot: fakeHot{}}).Handler()
	for _, u := range []string{"/", "/healthz", "/readyz", "/api/v1/prices", "/api/v1/windows/NVDA",
		"/api/v1/latency", "/api/v1/venues", "/api/v1/demo-crash", "/api/v1/agent-notes", "/metrics"} {
		if rr, _ := get(t, h, u); rr.Code != 200 {
			t.Errorf("%s: %d", u, rr.Code)
		}
	}
	_, body := get(t, h, "/api/v1/demo-crash")
	rows := body["alerts"].([]any)
	if rows[0].(map[string]any)["Severity"] != "warn" {
		t.Fatalf("demo-crash should be oldest first: %v", rows)
	}
	_, body = get(t, h, "/api/v1/latency")
	if body["meets_target"] != true {
		t.Fatalf("latency: %v", body)
	}
}

func TestReadyFailsWhenDBDown(t *testing.T) {
	h := (&Server{DB: &fakeDB{err: errors.New("down")}, Hot: fakeHot{}}).Handler()
	if rr, _ := get(t, h, "/readyz"); rr.Code != 503 {
		t.Fatalf("got %d", rr.Code)
	}
	if rr, _ := get(t, h, "/healthz"); rr.Code != 503 {
		t.Fatalf("healthz should fail when db is down: %d", rr.Code)
	}
}

type downHot struct{ fakeHot }

func (downHot) Ping(context.Context) error { return errors.New("redis down") }

func TestHealthzFailsWhenRedisDown(t *testing.T) {
	h := (&Server{DB: &fakeDB{}, Hot: downHot{}}).Handler()
	if rr, _ := get(t, h, "/healthz"); rr.Code != 503 {
		t.Fatalf("healthz should fail when redis is down: %d", rr.Code)
	}
}

func TestSSE(t *testing.T) {
	ch := make(chan string, 1)
	srv := httptest.NewServer((&Server{DB: &fakeDB{}, Hot: fakeHot{ch}}).Handler())
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/api/v1/alerts/stream")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatal(resp.Header)
	}
	ch <- `{"symbol":"NVDA"}`
	sc := bufio.NewScanner(resp.Body)
	for sc.Scan() {
		if sc.Text() == `data: {"symbol":"NVDA"}` {
			return
		}
	}
	t.Fatal("no event")
}
