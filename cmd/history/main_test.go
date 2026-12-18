package main

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stone-age-io/kit/health"
	"github.com/stone-age-io/kit/health/healthtest"
	"github.com/stone-age-io/services/history"
)

type noPlatform struct{}

func (noPlatform) Get(context.Context, string, any) error { return context.DeadlineExceeded }

func newService(t *testing.T) *history.Service {
	t.Helper()
	svc, err := history.New(history.Config{OrgCode: "acme", MetricsURL: "http://127.0.0.1:1", EventsURL: "http://127.0.0.1:1"},
		slog.New(slog.DiscardHandler), history.NewMetrics(prometheus.NewRegistry()), noPlatform{})
	if err != nil {
		t.Fatal(err)
	}
	return svc
}

// Not started, so nats and both stores fail: a 503 that must still follow
// the wire format.
func TestReadinessConforms(t *testing.T) {
	var reg health.Registry
	newService(t).RegisterChecks(&reg)
	healthtest.Conform(t, httpHandler(&reg, "", http.NotFoundHandler()))
}

// /inventory is the organization's layout: with METRICS_TOKEN set it asks for
// the token, as /metrics does.
func TestInventoryAsksForTheMetricsToken(t *testing.T) {
	var reg health.Registry
	inv := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte("stone_thing_info 1\n")) })
	h := httpHandler(&reg, "s3cret", inv)

	for _, tc := range []struct {
		auth string
		want int
	}{{"", 401}, {"Bearer wrong", 401}, {"Bearer s3cret", 200}} {
		req := httptest.NewRequest("GET", "/inventory", nil)
		if tc.auth != "" {
			req.Header.Set("Authorization", tc.auth)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != tc.want {
			t.Errorf("Authorization %q: %d, want %d", tc.auth, rec.Code, tc.want)
		}
	}
	rec := httptest.NewRecorder()
	httpHandler(&reg, "", inv).ServeHTTP(rec, httptest.NewRequest("GET", "/inventory", nil))
	if rec.Code != 200 {
		t.Errorf("no METRICS_TOKEN: %d, want 200", rec.Code)
	}
}

func TestConfigFromEnv(t *testing.T) {
	base := map[string]string{"ORG_CODE": "acme", "METRICS_URL": "http://vm:8428", "EVENTS_URL": "http://vl:9428"}
	load := func(over map[string]string, unset ...string) (history.Config, error) {
		env := map[string]string{}
		for k, v := range base {
			env[k] = v
		}
		for k, v := range over {
			env[k] = v
		}
		for _, k := range unset {
			delete(env, k)
		}
		return configFromEnv(func(k string) string { return env[k] },
			func(k string) (string, bool) { v, ok := env[k]; return v, ok })
	}

	cfg, err := load(nil)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg.DropFields, []string{"cred"}) || len(cfg.Streams) != 0 {
		t.Errorf("defaults: drop %v streams %v, want [cred] and none", cfg.DropFields, cfg.Streams)
	}

	cfg, err = load(map[string]string{"STREAMS": " ACC_EVENTS, ,TELEMETRY ", "DROP_FIELDS": "", "MAX_RANGE": "720h", "MAX_EVENTS": "50"})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(cfg.Streams, []string{"ACC_EVENTS", "TELEMETRY"}) || len(cfg.DropFields) != 0 ||
		cfg.MaxRange != 720*time.Hour || cfg.MaxEvents != 50 {
		t.Errorf("parsed: %+v", cfg)
	}

	for _, tc := range []struct {
		over  map[string]string
		unset []string
		want  string
	}{
		{nil, []string{"ORG_CODE"}, "ORG_CODE"},
		{map[string]string{"ORG_CODE": "Acme Corp"}, nil, "ORG_CODE"},
		{nil, []string{"EVENTS_URL"}, "EVENTS_URL"},
		{map[string]string{"MAX_POINTS": "0"}, nil, "MAX_POINTS"},
		{map[string]string{"QUERY_TIMEOUT": "soon"}, nil, "QUERY_TIMEOUT"},
	} {
		if _, err := load(tc.over, tc.unset...); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Errorf("%v unset %v: %v, want an error naming %s", tc.over, tc.unset, err, tc.want)
		}
	}
}
