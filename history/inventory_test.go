package history

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

func TestInventoryExposition(t *testing.T) {
	var b bytes.Buffer
	things, locations := writeInventory(&b, "acme", &inventory{
		Organization: "acme",
		Things: []inventoryItem{
			{Code: "TP-1", Name: `Lobby "north" probe`, Type: "temp-probe", Location: "RM-1", LocationPath: "SITE-1/BLD-A/RM-1"},
			{Code: "GW-1", Name: "Gateway", Type: "agents"}, // no location: the labels are left out
			{Code: "", Name: "no code"},
			{Code: "TP-1", Name: "a second TP-1"},
		},
		Locations: []inventoryItem{
			{Code: "RM-1", Name: "Room 1\nwest", Type: "room", Path: "SITE-1/BLD-A/RM-1"},
			{Code: "SITE-1", Name: `C:\site`, Path: "SITE-1"},
		},
	})
	want := `# HELP stone_thing_info A Thing in the inventory, with its name, type and location. The value is always 1.
# TYPE stone_thing_info gauge
stone_thing_info{org="acme",thing="TP-1",name="Lobby \"north\" probe",thing_type="temp-probe",location="RM-1",location_path="SITE-1/BLD-A/RM-1"} 1
stone_thing_info{org="acme",thing="GW-1",name="Gateway",thing_type="agents"} 1
# HELP stone_location_info A Location in the inventory, with its name, type and path. The value is always 1.
# TYPE stone_location_info gauge
stone_location_info{org="acme",location="RM-1",name="Room 1\nwest",location_type="room",location_path="SITE-1/BLD-A/RM-1"} 1
stone_location_info{org="acme",location="SITE-1",name="C:\\site",location_path="SITE-1"} 1
`
	if b.String() != want || things != 2 || locations != 2 {
		t.Fatalf("got %d things %d locations\n%s\nwant\n%s", things, locations, b.String(), want)
	}
	// What VictoriaMetrics will scrape must parse as the text format.
	p := expfmt.NewTextParser(model.LegacyValidation)
	families, err := p.TextToMetricFamilies(strings.NewReader(b.String()))
	if err != nil {
		t.Fatalf("the exposition does not parse: %v", err)
	}
	if n := len(families["stone_thing_info"].GetMetric()); n != 2 {
		t.Errorf("parsed %d stone_thing_info series, want 2", n)
	}
}

func newInventoryService(t *testing.T, p Platform) *Service {
	t.Helper()
	s, err := New(Config{OrgCode: "acme", MetricsURL: "http://x", EventsURL: "http://y"},
		slog.New(slog.NewTextHandler(testLog{t}, nil)), NewMetrics(prometheus.NewRegistry()), p)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func TestInventoryKeepsTheLastGoodAnswer(t *testing.T) {
	p := &fakePlatform{}
	s := newInventoryService(t, p)
	h := s.InventoryHandler()
	ctx := context.Background()

	// Before the first answer: 503, and the age counts from start.
	p.set(nil, errors.New("connection refused"))
	if err := s.refreshInventory(ctx); err == nil {
		t.Fatal("no error from a failed read")
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/inventory", nil))
	if rec.Code != 503 {
		t.Errorf("before the first answer: %d, want 503", rec.Code)
	}
	if r := s.checkInventory(ctx); r.State != "warn" || !strings.Contains(r.Detail, "connection refused") {
		t.Errorf("check before the first answer: %+v", r)
	}

	p.set(&inventory{Organization: "acme", Things: []inventoryItem{{Code: "TP-1", Name: "probe"}}}, nil)
	if err := s.refreshInventory(ctx); err != nil {
		t.Fatal(err)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/inventory", nil))
	if rec.Code != 200 || !strings.Contains(rec.Body.String(), `thing="TP-1"`) {
		t.Fatalf("after an answer: %d %s", rec.Code, rec.Body)
	}
	if age := s.inventoryAge(); age > 5 {
		t.Errorf("age %v right after a read", age)
	}
	if r := s.checkInventory(ctx); r.State != "ok" || !strings.Contains(r.Detail, "1 things") {
		t.Errorf("check after an answer: %+v", r)
	}

	// Another organization's inventory is refused, and the last one stays.
	p.set(&inventory{Organization: "other", Things: []inventoryItem{{Code: "X-1"}}}, nil)
	if err := s.refreshInventory(ctx); err == nil || !strings.Contains(err.Error(), `"other"`) {
		t.Fatalf("another organization's inventory: %v", err)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest("GET", "/inventory", nil))
	if !strings.Contains(rec.Body.String(), `thing="TP-1"`) || strings.Contains(rec.Body.String(), "X-1") {
		t.Errorf("after a refused answer: %s", rec.Body)
	}
	if got := testutil.ToFloat64(s.m.inventoryErrors); got != 2 {
		t.Errorf("history_inventory_errors_total = %v, want 2", got)
	}

	// A failure is only a warning once the inventory is stale.
	s.inv.Load().at = time.Now().Add(-10 * time.Minute)
	if r := s.checkInventory(ctx); r.State != "warn" || !strings.Contains(r.Detail, "the last read failed") {
		t.Errorf("check when stale: %+v", r)
	}
}

// The loop reads the inventory every interval, through the platform session.
func TestInventoryLoopReadsEachInterval(t *testing.T) {
	p := &fakePlatform{inv: &inventory{Organization: "acme"}}
	s := newInventoryService(t, p)
	s.cfg.InventoryInterval = 20 * time.Millisecond
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { s.inventoryLoop(ctx); close(done) }()
	waitFor(t, "three reads", func() bool {
		p.mu.Lock()
		defer p.mu.Unlock()
		return p.n >= 3
	})
	cancel()
	<-done
}
