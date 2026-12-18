package history

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/stone-age-io/kit/health"
)

// These tests need a real VictoriaMetrics and VictoriaLogs, at the URLs in
// HISTORY_TEST_METRICS_URL and HISTORY_TEST_EVENTS_URL. VictoriaMetrics must
// run with -dedup.minScrapeInterval=1ms, as ADR 0010 rule 4 says. Without
// the URLs they are skipped, except in CI, where they fail. Each test uses
// an organization code of its own, so a database can be reused.
func backends(t *testing.T) (metricsURL, eventsURL string) {
	t.Helper()
	metricsURL, eventsURL = os.Getenv("HISTORY_TEST_METRICS_URL"), os.Getenv("HISTORY_TEST_EVENTS_URL")
	if metricsURL == "" || eventsURL == "" {
		if os.Getenv("CI") != "" {
			t.Fatal("CI is set and HISTORY_TEST_METRICS_URL or HISTORY_TEST_EVENTS_URL is not")
		}
		t.Skip("set HISTORY_TEST_METRICS_URL and HISTORY_TEST_EVENTS_URL to run against real VictoriaMetrics and VictoriaLogs")
	}
	return strings.TrimRight(metricsURL, "/"), strings.TrimRight(eventsURL, "/")
}

func randomOrg(t *testing.T) string {
	b := make([]byte, 4)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return "it-" + hex.EncodeToString(b)
}

// promAnswer is the part of a Prometheus API answer the tests read.
type promAnswer struct {
	Status string `json:"status"`
	Data   struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// ask sends a query through the service and decodes a successful answer.
func ask(t *testing.T, nc *nats.Conn, subject string, req any) []byte {
	t.Helper()
	body, _ := json.Marshal(req)
	m, err := nc.Request(subject, body, 10*time.Second)
	if err != nil {
		t.Fatalf("%s: %v", subject, err)
	}
	if code := m.Header.Get("Nats-Service-Error-Code"); code != "" {
		t.Fatalf("%s %s: %s %s: %s", subject, body, code, m.Header.Get("Nats-Service-Error"), m.Data)
	}
	return m.Data
}

func promResult(t *testing.T, b []byte) promAnswer {
	t.Helper()
	var a promAnswer
	if err := json.Unmarshal(b, &a); err != nil || a.Status != "success" {
		t.Fatalf("not a Prometheus answer (%v): %s", err, b)
	}
	return a
}

func logLines(t *testing.T, b []byte) []map[string]any {
	t.Helper()
	var out []map[string]any
	sc := bufio.NewScanner(bytes.NewReader(b))
	for sc.Scan() {
		var rec map[string]any
		if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
			t.Fatalf("not a JSON line: %q", sc.Text())
		}
		out = append(out, rec)
	}
	return out
}

// eventually retries a check that waits on a store making new data
// searchable, which takes a second or so in both.
func eventually(t *testing.T, what string, check func() error) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %v", what, err)
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// Messages go from the streams to the real stores, come back through the
// query endpoints, and the inventory joins them by location, as a
// dashboard would.
func TestAgainstRealStores(t *testing.T) {
	metricsURL, eventsURL := backends(t)
	org := randomOrg(t)
	t.Logf("org %s", org)

	ns := runServer(t, nil)
	nc := connect(t, ns)
	js, _ := jetstream.New(nc)
	appStream(t, js, "APP")
	kv := twinBucket(t, js)

	reading := time.Now().Add(-2 * time.Minute).UTC().Truncate(time.Second)
	publish(t, js, "temp-probe.TP-1.telemetry", fmt.Sprintf(`{"ts":%q,"celsius":21.5,"door":true,"label":"lobby"}`, reading.Format(time.RFC3339)))
	publish(t, js, "temp-probe.TP-2.telemetry", fmt.Sprintf(`{"ts":%q,"celsius":18.5}`, reading.Format(time.RFC3339)))
	hdr := nats.Header{}
	hdr.Set(nats.MsgIdHdr, "tap-"+org)
	if _, err := js.PublishMsg(context.Background(), &nats.Msg{Subject: "acc.DC-1.evt.door.tap", Header: hdr,
		Data: []byte(`{"result":"denied","reason":"schedule","cred":"0xDEADBEEF","card":{"cred":"x","format":"h10301"},"kind":"theirs"}`)}); err != nil {
		t.Fatal(err)
	}
	publish(t, js, "acc.DC-1.evt.door.held", `not json at all`)
	if _, err := kv.Put(context.Background(), "thing.TP-1.setpoint", []byte(`22`)); err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Put(context.Background(), "location.RM-1.status", []byte(`"cleaning"`)); err != nil {
		t.Fatal(err)
	}

	cfg := Config{
		OrgCode: org, MetricsURL: metricsURL, EventsURL: eventsURL, Streams: []string{"APP"}, DropFields: []string{"cred"},
		BatchWait: 100 * time.Millisecond, InventoryInterval: time.Hour, RetryDelay: 100 * time.Millisecond,
		Redelivery: []time.Duration{time.Second}, QueryTimeout: 10 * time.Second,
	}
	p := &fakePlatform{inv: &inventory{
		Organization: org,
		Things: []inventoryItem{
			{Code: "TP-1", Name: `Lobby "north" probe`, Type: "temp-probe", Location: "RM-1", LocationPath: "SITE-1/RM-1"},
			{Code: "TP-2", Name: "Hall probe", Type: "temp-probe", Location: "RM-2", LocationPath: "SITE-1/RM-2"},
		},
		Locations: []inventoryItem{{Code: "RM-1", Name: "Lobby", Path: "SITE-1/RM-1"}, {Code: "RM-2", Name: "Hall", Path: "SITE-1/RM-2"}},
	}}
	s, err := New(cfg, slog.New(slog.NewTextHandler(testLog{t}, nil)), NewMetrics(prometheus.NewRegistry()), p)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(nc); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	svc, err := s.AddService("1.2.3", "HIST-1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Stop() })

	waitFor(t, "every message acknowledged", func() bool {
		for _, stream := range []string{"APP", TwinStream} {
			c, err := js.Consumer(context.Background(), stream, ConsumerName)
			if err != nil {
				return false
			}
			info, err := c.Info(context.Background())
			if err != nil || info.NumPending != 0 || info.NumAckPending != 0 {
				return false
			}
		}
		return true
	})

	var reg health.Registry
	s.RegisterChecks(&reg)
	for _, r := range reg.Run(context.Background(), "test", time.Second).Checks {
		if (r.Name == "metrics_store" || r.Name == "events_store" || r.Name == "streams" || r.Name == "nats") && r.State != health.StateOK {
			t.Errorf("readiness %s: %s %s", r.Name, r.State, r.Detail)
		}
	}

	t.Run("telemetry", func(t *testing.T) {
		eventually(t, "thing_celsius", func() error {
			a := promResult(t, ask(t, nc, SubjectMetricsQuery, map[string]any{"query": fmt.Sprintf(`thing_celsius{org=%q,thing="TP-1"}`, org)}))
			if len(a.Data.Result) != 1 || a.Data.Result[0].Value[1] != "21.5" {
				return fmt.Errorf("result %+v", a.Data.Result)
			}
			if m := a.Data.Result[0].Metric; m["kind"] != "temp-probe" || m["label"] != "" {
				return fmt.Errorf("labels %v", m)
			}
			return nil
		})
		a := promResult(t, ask(t, nc, SubjectMetricsQuery, map[string]any{"query": fmt.Sprintf(`thing_door{org=%q}`, org)}))
		if len(a.Data.Result) != 1 || a.Data.Result[0].Value[1] != "1" {
			t.Errorf("thing_door: %+v", a.Data.Result)
		}
		// The sample is stored at the payload's ts, not when it arrived.
		a = promResult(t, ask(t, nc, SubjectMetricsQueryRange, map[string]any{
			"query": fmt.Sprintf(`thing_celsius{org=%q,thing="TP-1"}`, org),
			"start": reading.Add(-time.Minute).Unix(), "end": time.Now().Unix(), "step": "1s",
		}))
		if len(a.Data.Result) != 1 || len(a.Data.Result[0].Values) == 0 {
			t.Fatalf("range: %+v", a.Data.Result)
		}
		if first := a.Data.Result[0].Values[0][0].(float64); int64(first) != reading.Unix() {
			t.Errorf("first point at %v, want the payload ts %v", time.Unix(int64(first), 0).UTC(), reading)
		}
	})

	t.Run("twin numbers", func(t *testing.T) {
		eventually(t, "twin_setpoint", func() error {
			a := promResult(t, ask(t, nc, SubjectMetricsQuery, map[string]any{"query": fmt.Sprintf(`twin_setpoint{org=%q,thing="TP-1"}`, org)}))
			if len(a.Data.Result) != 1 || a.Data.Result[0].Value[1] != "22" {
				return fmt.Errorf("result %+v", a.Data.Result)
			}
			return nil
		})
	})

	start := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	t.Run("events", func(t *testing.T) {
		var recs []map[string]any
		eventually(t, "the tap event", func() error {
			recs = logLines(t, ask(t, nc, SubjectEventsQuery, map[string]any{
				"query": fmt.Sprintf(`org:%s kind:acc subject:"acc.DC-1.evt.door.tap"`, org), "start": start, "limit": 10,
			}))
			if len(recs) != 1 {
				return fmt.Errorf("%d records", len(recs))
			}
			return nil
		})
		r := recs[0]
		if r["result"] != "denied" || r["reason"] != "schedule" || r["code"] != "DC-1" || r["msg_id"] != "tap-"+org ||
			r["payload.kind"] != "theirs" || r["card.format"] != "h10301" {
			t.Errorf("record %v", r)
		}
		for k, v := range r {
			if strings.Contains(k, "cred") || v == "0xDEADBEEF" {
				t.Errorf("a dropped field was stored: %s=%v", k, v)
			}
		}
		recs = logLines(t, ask(t, nc, SubjectEventsQuery, map[string]any{
			"query": fmt.Sprintf(`org:%s kind:acc raw:*`, org), "start": start, "limit": 10,
		}))
		if len(recs) != 1 || recs[0]["raw"] != "not json at all" {
			t.Errorf("raw record: %v", recs)
		}
	})

	t.Run("twin text", func(t *testing.T) {
		var recs []map[string]any
		eventually(t, "the status change", func() error {
			recs = logLines(t, ask(t, nc, SubjectEventsQuery, map[string]any{
				"query": fmt.Sprintf(`org:%s kind:twin prop:status`, org), "start": start, "limit": 10,
			}))
			if len(recs) != 1 {
				return fmt.Errorf("%d records", len(recs))
			}
			return nil
		})
		if r := recs[0]; r["value"] != "cleaning" || r["location"] != "RM-1" || r["code"] != "RM-1" {
			t.Errorf("record %v", r)
		}
	})

	t.Run("backend errors", func(t *testing.T) {
		m, err := nc.Request(SubjectMetricsQuery, []byte(`{"query":"rat(x"}`), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if code := m.Header.Get("Nats-Service-Error-Code"); code != "400" || !bytes.Contains(m.Data, []byte("error")) {
			t.Errorf("bad MetricsQL: %s %q", code, m.Data)
		}
		m, err = nc.Request(SubjectEventsQuery, []byte(`{"query":"foo:(","start":"`+start+`","limit":1}`), 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		if code := m.Header.Get("Nats-Service-Error-Code"); code != "400" || len(m.Data) == 0 {
			t.Errorf("bad LogsQL: %s %q", code, m.Data)
		}
	})

	// The join of ADR 0010 rule 1: VictoriaMetrics reads /inventory, here by
	// importing what a scrape would get, and the dashboard query groups the
	// readings by location.
	t.Run("inventory join", func(t *testing.T) {
		if err := s.refreshInventory(context.Background()); err != nil {
			t.Fatal(err)
		}
		rec := httptest.NewRecorder()
		s.InventoryHandler().ServeHTTP(rec, httptest.NewRequest("GET", "/inventory", nil))
		if rec.Code != 200 {
			t.Fatalf("/inventory: %d", rec.Code)
		}
		resp, err := http.Post(metricsURL+"/api/v1/import/prometheus", "text/plain", rec.Body)
		if err != nil {
			t.Fatal(err)
		}
		msg, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if resp.StatusCode != 204 {
			t.Fatalf("import: %d %s", resp.StatusCode, msg)
		}

		query := fmt.Sprintf(`avg by (location) (
  thing_celsius{org=%q}
    * on(org, thing) group_left(name, location, location_path)
      (stone_thing_info{org=%q} @ now())
)`, org, org)
		eventually(t, "the join", func() error {
			a := promResult(t, ask(t, nc, SubjectMetricsQuery, map[string]any{"query": query}))
			got := map[string]any{}
			for _, r := range a.Data.Result {
				got[r.Metric["location"]] = r.Value[1]
			}
			if len(got) != 2 || got["RM-1"] != "21.5" || got["RM-2"] != "18.5" {
				return fmt.Errorf("by location %v", got)
			}
			return nil
		})
		// @ now(), as a dashboard asks: a plain instant query does not see a
		// point newer than -search.latencyOffset (30s by default).
		a := promResult(t, ask(t, nc, SubjectMetricsQuery, map[string]any{"query": fmt.Sprintf(`stone_thing_info{org=%q,thing="TP-1"} @ now()`, org)}))
		if len(a.Data.Result) != 1 || a.Data.Result[0].Metric["name"] != `Lobby "north" probe` {
			t.Errorf("the name did not come through the scrape unchanged: %+v", a.Data.Result)
		}
	})
}

// While VictoriaLogs refuses writes, events wait in the stream, and they are
// written once it is back.
func TestARealStoreOutage(t *testing.T) {
	metricsURL, eventsURL := backends(t)
	org := randomOrg(t)

	// A proxy in front of VictoriaLogs that can refuse.
	down := make(chan bool, 1)
	down <- true
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		d := <-down
		down <- d
		if d {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		req, _ := http.NewRequestWithContext(r.Context(), r.Method, eventsURL+r.URL.RequestURI(), r.Body)
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	t.Cleanup(proxy.Close)

	ns := runServer(t, nil)
	nc := connect(t, ns)
	js, _ := jetstream.New(nc)
	appStream(t, js, "APP")
	twinBucket(t, js)
	for i := range 3 {
		publish(t, js, "acc.DC-1.evt.door.tap", fmt.Sprintf(`{"n":%d}`, i))
	}
	cfg := Config{
		OrgCode: org, MetricsURL: metricsURL, EventsURL: proxy.URL, Streams: []string{"APP"},
		BatchWait: 100 * time.Millisecond, InventoryInterval: time.Hour, RetryDelay: 100 * time.Millisecond,
		Redelivery: []time.Duration{500 * time.Millisecond},
	}
	s, err := New(cfg, slog.New(slog.NewTextHandler(testLog{t}, nil)), NewMetrics(prometheus.NewRegistry()), &fakePlatform{inv: &inventory{Organization: org}})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(nc); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)

	time.Sleep(2 * time.Second) // several deliveries, all refused
	if info := consumerInfo(t, js, "APP"); info.NumAckPending != 3 || info.NumRedelivered == 0 {
		t.Fatalf("while down: ack pending %d, redelivered %d; want 3 waiting and some delivered again", info.NumAckPending, info.NumRedelivered)
	}
	if r := s.checkStore("VictoriaLogs", proxy.URL, s.events.probe)(context.Background()); r.State != health.StateFail {
		t.Errorf("events_store while down: %+v", r)
	}

	<-down
	down <- false
	waitFor(t, "the events acknowledged", func() bool { return consumerInfo(t, js, "APP").NumAckPending == 0 })
	eventually(t, "three events, once each", func() error {
		form := fmt.Sprintf("query=org:%s+kind:acc&limit=10&start=%s", org, time.Now().Add(-time.Hour).UTC().Format(time.RFC3339))
		resp, err := http.Post(eventsURL+"/select/logsql/query", "application/x-www-form-urlencoded", strings.NewReader(form))
		if err != nil {
			return err
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		if n := len(logLines(t, b)); n != 3 {
			return fmt.Errorf("%d records", n)
		}
		return nil
	})
}
