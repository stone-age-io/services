package history

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/nats-io/nats.go/micro"
)

// queryService runs the service with its endpoints on an embedded server.
func queryService(t *testing.T, f *fakeStores, mod func(*server.Options), cfgMod func(*Config)) (*nats.Conn, *Service) {
	t.Helper()
	ns := runServer(t, mod)
	nc := connect(t, ns)
	js, _ := jetstream.New(nc)
	twinBucket(t, js)
	cfg := testConfig(f)
	if cfgMod != nil {
		cfgMod(&cfg)
	}
	s := startService(t, nc, cfg, nil)
	svc, err := s.AddService("1.2.3", "HIST-1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Stop() })
	return nc, s
}

func request(t *testing.T, nc *nats.Conn, subject, body string) *nats.Msg {
	t.Helper()
	msg, err := nc.Request(subject, []byte(body), 5*time.Second)
	if err != nil {
		t.Fatalf("%s %s: %v", subject, body, err)
	}
	return msg
}

func errorOf(m *nats.Msg) (code, desc string) {
	return m.Header.Get(micro.ErrorCodeHeader), m.Header.Get(micro.ErrorHeader)
}

func TestQueriesPassTheBackendAnswerThrough(t *testing.T) {
	f := newFakeStores(t)
	nc, _ := queryService(t, f, nil, nil)

	want := `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"thing":"TP-1"},"value":[1734515970,"21.5"]}]}}`
	f.set(func(f *fakeStores) { f.answerBody = want })
	m := request(t, nc, SubjectMetricsQuery, `{"query":"thing_celsius","time":1734515970}`)
	if code, desc := errorOf(m); code != "" || string(m.Data) != want {
		t.Fatalf("answer %q error %s %s, want the backend body unchanged", m.Data, code, desc)
	}
	f.mu.Lock()
	path, form := f.lastPath, f.lastForm
	f.mu.Unlock()
	if path != "/api/v1/query" || form.Get("query") != "thing_celsius" || form.Get("time") != "1734515970" || form.Get("timeout") != "2s" {
		t.Errorf("forwarded %s %v", path, form)
	}

	m = request(t, nc, SubjectMetricsQueryRange, `{"query":"up","start":"2026-12-18T00:00:00Z","end":"2026-12-18T06:00:00Z","step":"60s"}`)
	f.mu.Lock()
	path, form = f.lastPath, f.lastForm
	f.mu.Unlock()
	if code, _ := errorOf(m); code != "" || path != "/api/v1/query_range" || form.Get("step") != "60s" {
		t.Errorf("range: error %s, forwarded %s %v", code, path, form)
	}

	lines := `{"_time":"2026-12-18T09:00:00Z","_msg":"acc.DC-1.evt.door.tap"}` + "\n"
	f.set(func(f *fakeStores) { f.answerBody = lines })
	m = request(t, nc, SubjectEventsQuery, `{"query":"kind:acc result:denied","start":"2026-12-17T00:00:00Z","limit":50}`)
	f.mu.Lock()
	path, form = f.lastPath, f.lastForm
	f.mu.Unlock()
	if code, _ := errorOf(m); code != "" || string(m.Data) != lines || path != "/select/logsql/query" ||
		form.Get("limit") != "50" || form.Get("query") != "kind:acc result:denied" || form.Has("end") {
		t.Errorf("events: %q error %s, forwarded %s %v", m.Data, code, path, form)
	}
}

func TestQueriesTheServiceRefuses(t *testing.T) {
	f := newFakeStores(t)
	nc, _ := queryService(t, f, nil, func(c *Config) { c.MaxRange = 24 * time.Hour; c.MaxPoints = 100; c.MaxEvents = 10 })
	for _, tc := range []struct{ subject, body, code, desc string }{
		{SubjectMetricsQuery, `not json`, "400", "invalid request JSON"},
		{SubjectMetricsQuery, `{}`, "400", "query is required"},
		{SubjectMetricsQuery, `{"query":"up","time":"noon"}`, "400", "time"},
		{SubjectMetricsQuery, `{"query":"up","time":[1]}`, "400", "string or a number"},
		{SubjectMetricsQueryRange, `{"query":"up","start":"0","end":"60"}`, "400", "step are required"},
		{SubjectMetricsQueryRange, `{"query":"up","start":"60","end":"0","step":"1"}`, "400", "end is before start"},
		{SubjectMetricsQueryRange, `{"query":"up","start":"0","end":"60","step":"0s"}`, "400", "more than zero"},
		{SubjectMetricsQueryRange, `{"query":"up","start":"0","end":"60","step":"fast"}`, "400", "step"},
		{SubjectMetricsQueryRange, `{"query":"up","start":"2026-12-01T00:00:00Z","end":"2026-12-18T00:00:00Z","step":"1h"}`, "422", "MAX_RANGE"},
		{SubjectMetricsQueryRange, `{"query":"up","start":0,"end":3600,"step":"15s"}`, "422", "MAX_POINTS"},
		{SubjectEventsQuery, `{"query":"*","limit":5}`, "400", "start and limit are required"},
		{SubjectEventsQuery, `{"query":"*","start":"2026-12-18T00:00:00Z"}`, "400", "start and limit are required"},
		{SubjectEventsQuery, `{"query":"*","start":"2026-12-18T00:00:00Z","limit":"lots"}`, "400", "whole number"},
		{SubjectEventsQuery, `{"query":"*","start":"2026-12-18T00:00:00Z","limit":0}`, "400", "whole number"},
		{SubjectEventsQuery, `{"query":"*","start":"2026-12-18T00:00:00Z","limit":11}`, "422", "MAX_EVENTS"},
		{SubjectEventsQuery, `{"query":"*","start":"2026-12-01T00:00:00Z","end":"2026-12-18T00:00:00Z","limit":5}`, "422", "MAX_RANGE"},
	} {
		code, desc := errorOf(request(t, nc, tc.subject, tc.body))
		if code != tc.code || !strings.Contains(desc, tc.desc) {
			t.Errorf("%s %s: %s %q, want %s with %q", tc.subject, tc.body, code, desc, tc.code, tc.desc)
		}
	}
	// A step in days is read, and passes the point limit when it should.
	if code, desc := errorOf(request(t, nc, SubjectMetricsQueryRange, `{"query":"up","start":"0","end":"86400","step":"1d"}`)); code != "" {
		t.Errorf("step 1d: %s %s", code, desc)
	}
}

func TestBackendErrorsKeepTheirBody(t *testing.T) {
	f := newFakeStores(t)
	nc, _ := queryService(t, f, nil, nil)
	for _, tc := range []struct {
		status    int
		body      string
		code, has string
	}{
		{422, `{"status":"error","errorType":"bad_data","error":"unknown function rat"}`, "400", "refused the query (422)"},
		{400, `cannot parse query`, "400", "refused the query (400)"},
		{503, `{"status":"error","error":"storage unavailable"}`, "503", "answered 503"},
	} {
		f.set(func(f *fakeStores) { f.answerStatus, f.answerBody = tc.status, tc.body })
		m := request(t, nc, SubjectMetricsQuery, `{"query":"rat(x)"}`)
		code, desc := errorOf(m)
		if code != tc.code || !strings.Contains(desc, tc.has) || string(m.Data) != tc.body {
			t.Errorf("backend %d: %s %q data %q, want %s with the backend body", tc.status, code, desc, m.Data, tc.code)
		}
	}
}

func TestAnUnreachableBackendIs503(t *testing.T) {
	f := newFakeStores(t)
	nc, _ := queryService(t, f, nil, func(c *Config) { c.MetricsURL = "http://127.0.0.1:1" })
	if code, desc := errorOf(request(t, nc, SubjectMetricsQuery, `{"query":"up"}`)); code != "503" || !strings.Contains(desc, "did not answer") {
		t.Errorf("%s %q, want 503", code, desc)
	}
}

func TestASlowQueryIs504(t *testing.T) {
	f := newFakeStores(t)
	nc, _ := queryService(t, f, nil, func(c *Config) { c.QueryTimeout = 200 * time.Millisecond })
	f.set(func(f *fakeStores) { f.answerDelay = 2 * time.Second })
	if code, desc := errorOf(request(t, nc, SubjectMetricsQuery, `{"query":"up"}`)); code != "504" || !strings.Contains(desc, "QUERY_TIMEOUT") {
		t.Errorf("%s %q, want 504", code, desc)
	}
}

// A result over the NATS payload limit is refused whole, never cut short.
func TestAResultTooLargeForNATSIs413(t *testing.T) {
	f := newFakeStores(t)
	nc, _ := queryService(t, f, func(o *server.Options) { o.MaxPayload = 4096 }, nil)
	f.set(func(f *fakeStores) { f.answerBody = strings.Repeat("x", 5000) })
	m := request(t, nc, SubjectMetricsQuery, `{"query":"up"}`)
	if code, desc := errorOf(m); code != "413" || !strings.Contains(desc, "4096") || len(m.Data) != 0 {
		t.Errorf("%s %q with %d bytes, want 413 and no data", code, desc, len(m.Data))
	}
}

// Queries run side by side, up to MAX_CONCURRENT; one more is refused at
// once.
func TestQueriesBeyondMaxConcurrentAreRefusedAtOnce(t *testing.T) {
	f := newFakeStores(t)
	nc, s := queryService(t, f, nil, func(c *Config) { c.MaxConcurrent = 2 })
	block := make(chan struct{})
	f.set(func(f *fakeStores) { f.block = block })

	var wg sync.WaitGroup
	results := make(chan *nats.Msg, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := nc.Request(SubjectMetricsQuery, []byte(`{"query":"up"}`), 5*time.Second)
			if err != nil {
				t.Error(err)
				return
			}
			results <- m
		}()
	}
	waitFor(t, "two queries running", func() bool { return len(s.sem) == 2 })

	start := time.Now()
	code, desc := errorOf(request(t, nc, SubjectEventsQuery, `{"query":"*","start":"0","limit":1}`))
	if code != "503" || !strings.Contains(desc, "MAX_CONCURRENT") || time.Since(start) > time.Second {
		t.Errorf("third query: %s %q after %s, want an immediate 503", code, desc, time.Since(start))
	}

	close(block)
	wg.Wait()
	close(results)
	for m := range results {
		if code, desc := errorOf(m); code != "" {
			t.Errorf("a running query failed: %s %s", code, desc)
		}
	}
}

func TestServiceMetadataCarriesTheThingCode(t *testing.T) {
	f := newFakeStores(t)
	nc, _ := queryService(t, f, nil, nil)
	m := request(t, nc, "$SRV.INFO.history", "")
	if !strings.Contains(string(m.Data), `"code":"HIST-1"`) || !strings.Contains(string(m.Data), `"history.HIST-1.cmd.metrics.query"`) {
		t.Errorf("$SRV.INFO: %s", m.Data)
	}
}

func TestParseStep(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"60": time.Minute, "0.5": 500 * time.Millisecond, "5m": 5 * time.Minute, "1h30m": 90 * time.Minute,
		"1d": 24 * time.Hour, "2w": 14 * 24 * time.Hour,
	} {
		if got, err := parseStep(in); err != nil || got != want {
			t.Errorf("parseStep(%q) = %v, %v; want %v", in, got, err, want)
		}
	}
	for _, in := range []string{"", "d", "-5s", "0", "1y", "5x"} {
		if _, err := parseStep(in); err == nil {
			t.Errorf("parseStep(%q) accepted", in)
		}
	}
}

// The endpoints sit under the instance's Thing code (ADR 0008 rule 1), as the
// watchdog's do, and the unscoped subjects of v0.6.0 have no responder.
func TestEndpointsAreScopedByThingCode(t *testing.T) {
	nc, _ := queryService(t, newFakeStores(t), nil, nil)

	m := request(t, nc, "history.HIST-1.cmd.metrics.query", `{"query":"up"}`)
	if m.Header.Get("Nats-Service-Error-Code") != "" {
		t.Fatalf("the scoped subject answered with an error: %s", m.Header.Get("Nats-Service-Error"))
	}
	if _, err := nc.Request("history.cmd.metrics.query", []byte(`{"query":"up"}`), 300*time.Millisecond); err == nil {
		t.Error("history.cmd.metrics.query still has a responder")
	}
	for _, bad := range []string{"", "has.dot", "*"} {
		if _, err := CommandPrefix(bad); err == nil {
			t.Errorf("CommandPrefix(%q) accepted an invalid code", bad)
		}
	}
}
