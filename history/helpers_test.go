package history

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	natstest "github.com/nats-io/nats-server/v2/test"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
)

// runServer starts an embedded nats-server with JetStream. mod may change
// its options first.
func runServer(t *testing.T, mod func(*server.Options)) *server.Server {
	t.Helper()
	opts := natstest.DefaultTestOptions
	opts.Port = -1
	opts.JetStream = true
	opts.StoreDir = t.TempDir()
	if mod != nil {
		mod(&opts)
	}
	s := natstest.RunServer(&opts)
	t.Cleanup(s.Shutdown)
	return s
}

func connect(t *testing.T, s *server.Server, opts ...nats.Option) *nats.Conn {
	t.Helper()
	nc, err := nats.Connect(s.ClientURL(), opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(nc.Close)
	return nc
}

// fakeStores stands in for VictoriaMetrics and VictoriaLogs: it keeps what
// is written, can refuse writes, and answers queries with a body the test
// sets.
type fakeStores struct {
	t   *testing.T
	srv *httptest.Server

	mu           sync.Mutex
	lines        []importLine
	records      []map[string]any
	metricsDown  bool
	eventsDown   bool
	writes       map[string]int // attempts per store
	lastForm     url.Values
	lastPath     string
	answerStatus int
	answerBody   string
	answerDelay  time.Duration
	block        chan struct{} // when set, queries wait on it
}

func newFakeStores(t *testing.T) *fakeStores {
	f := &fakeStores{t: t, writes: map[string]int{}, answerStatus: 200, answerBody: `{"status":"success","data":{"resultType":"vector","result":[]}}`}
	f.srv = httptest.NewServer(http.HandlerFunc(f.serve))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeStores) serve(w http.ResponseWriter, r *http.Request) {
	switch {
	case r.URL.Path == "/api/v1/import":
		f.mu.Lock()
		f.writes["metrics"]++
		down := f.metricsDown
		f.mu.Unlock()
		if down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		sc := bufio.NewScanner(r.Body)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		var got []importLine
		for sc.Scan() {
			var l importLine
			if err := json.Unmarshal(sc.Bytes(), &l); err != nil {
				f.t.Errorf("bad import line %q: %v", sc.Text(), err)
			}
			got = append(got, l)
		}
		f.mu.Lock()
		f.lines = append(f.lines, got...)
		f.mu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	case r.URL.Path == "/insert/jsonline":
		if r.URL.Query().Get("_stream_fields") != "kind,code" {
			f.t.Errorf("stream fields %q, want kind,code", r.URL.Query().Get("_stream_fields"))
		}
		f.mu.Lock()
		f.writes["events"]++
		down := f.eventsDown
		f.mu.Unlock()
		if down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		sc := bufio.NewScanner(r.Body)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		var got []map[string]any
		for sc.Scan() {
			var rec map[string]any
			if err := json.Unmarshal(sc.Bytes(), &rec); err != nil {
				f.t.Errorf("bad jsonline %q: %v", sc.Text(), err)
			}
			got = append(got, rec)
		}
		f.mu.Lock()
		f.records = append(f.records, got...)
		f.mu.Unlock()
	case r.URL.Path == "/health":
		f.mu.Lock()
		down := f.eventsDown
		f.mu.Unlock()
		if down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, "OK")
	case r.Method == http.MethodGet && r.URL.Path == "/api/v1/query": // the readiness probe
		f.mu.Lock()
		down := f.metricsDown
		f.mu.Unlock()
		if down {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"scalar","result":[0,"1"]}}`)
	default: // a forwarded query
		_ = r.ParseForm()
		f.mu.Lock()
		f.lastForm, f.lastPath = r.PostForm, r.URL.Path
		status, body, delay, block := f.answerStatus, f.answerBody, f.answerDelay, f.block
		f.mu.Unlock()
		if block != nil {
			<-block
		}
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, body)
	}
}

func (f *fakeStores) set(fn func(f *fakeStores)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fn(f)
}

func (f *fakeStores) written() ([]importLine, []map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]importLine(nil), f.lines...), append([]map[string]any(nil), f.records...)
}

// fakePlatform answers GET /api/me/inventory.
type fakePlatform struct {
	mu  sync.Mutex
	inv *inventory
	err error
	n   int
}

func (p *fakePlatform) Get(_ context.Context, path string, out any) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.n++
	if path != InventoryPath {
		return io.ErrUnexpectedEOF
	}
	if p.err != nil {
		return p.err
	}
	b, _ := json.Marshal(p.inv)
	return json.Unmarshal(b, out)
}

func (p *fakePlatform) set(inv *inventory, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.inv, p.err = inv, err
}

// testConfig shortens every delay, so redelivery and retries happen within
// a test.
func testConfig(f *fakeStores, streams ...string) Config {
	return Config{
		OrgCode:           "acme",
		MetricsURL:        f.srv.URL,
		EventsURL:         f.srv.URL,
		Streams:           streams,
		DropFields:        []string{"cred"},
		BatchSize:         100,
		BatchWait:         50 * time.Millisecond,
		InventoryInterval: 50 * time.Millisecond,
		Redelivery:        []time.Duration{200 * time.Millisecond, 400 * time.Millisecond},
		RetryDelay:        50 * time.Millisecond,
		QueryTimeout:      2 * time.Second,
	}
}

func startService(t *testing.T, nc *nats.Conn, cfg Config, p Platform) *Service {
	t.Helper()
	if p == nil {
		p = &fakePlatform{inv: &inventory{Organization: "acme"}}
	}
	s, err := New(cfg, slog.New(slog.NewTextHandler(testLog{t}, nil)), NewMetrics(prometheus.NewRegistry()), p)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(nc); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Stop)
	return s
}

type testLog struct{ t *testing.T }

func (l testLog) Write(p []byte) (int, error) {
	l.t.Log(strings.TrimSpace(string(p)))
	return len(p), nil
}

// waitFor polls cond until it holds or 10 seconds pass.
func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// appStream makes a stream that holds three applications, as an
// organization's stream might. It names its kinds: a leading wildcard
// would overlap the JetStream API subjects, which the server refuses.
func appStream(t *testing.T, js jetstream.JetStream, name string) {
	t.Helper()
	_, err := js.CreateStream(context.Background(), jetstream.StreamConfig{
		Name: name, Subjects: []string{"temp-probe.>", "acc.>", "agents.>"},
	})
	if err != nil {
		t.Fatal(err)
	}
}

func twinBucket(t *testing.T, js jetstream.JetStream) jetstream.KeyValue {
	t.Helper()
	kv, err := js.CreateKeyValue(context.Background(), jetstream.KeyValueConfig{Bucket: "twin", History: 64})
	if err != nil {
		t.Fatal(err)
	}
	return kv
}

func consumerInfo(t *testing.T, js jetstream.JetStream, stream string) *jetstream.ConsumerInfo {
	t.Helper()
	c, err := js.Consumer(context.Background(), stream, ConsumerName)
	if err != nil {
		t.Fatal(err)
	}
	info, err := c.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return info
}

func publish(t *testing.T, js jetstream.JetStream, subject, body string) {
	t.Helper()
	if _, err := js.Publish(context.Background(), subject, []byte(body)); err != nil {
		t.Fatalf("publish %s: %v", subject, err)
	}
}

// The subjects of the instance the tests start, with Thing code HIST-1.
var (
	SubjectMetricsQuery      = "history.HIST-1.cmd." + EndpointMetricsQuery
	SubjectMetricsQueryRange = "history.HIST-1.cmd." + EndpointMetricsQueryRange
	SubjectEventsQuery       = "history.HIST-1.cmd." + EndpointEventsQuery
)
