package history

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats-server/v2/server"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"go.yaml.in/yaml/v3"
)

// contractRole reads the NATS role the contract template gives a history
// Thing. The test runs the service under exactly these subjects, so the
// role and the code cannot drift apart.
func contractRole(t *testing.T) *server.Permissions {
	t.Helper()
	b, err := os.ReadFile("../contract/nats_roles/history.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var role struct {
		Publish   []string `yaml:"publish_permissions"`
		Subscribe []string `yaml:"subscribe_permissions"`
	}
	if err := yaml.Unmarshal(b, &role); err != nil {
		t.Fatal(err)
	}
	if len(role.Publish) == 0 || len(role.Subscribe) == 0 {
		t.Fatalf("role has no permissions: %+v", role)
	}
	// No Response permission: the role sets no allow_response, so replies
	// go out through _INBOX.> as the platform grants it.
	return &server.Permissions{
		Publish:   &server.SubjectPermission{Allow: role.Publish},
		Subscribe: &server.SubjectPermission{Allow: role.Subscribe},
	}
}

// The contract role is enough for everything the service does: binding its
// consumers, reading and acknowledging, being delivered again after a store
// outage, binding again after its consumer is deleted, and serving its
// endpoints. Any permission violation fails the test.
func TestTheContractRoleIsEnough(t *testing.T) {
	ns := runServer(t, func(o *server.Options) {
		o.Users = []*server.User{
			{Username: "admin", Password: "admin"},
			{Username: "history", Password: "history", Permissions: contractRole(t)},
		}
	})
	admin := connect(t, ns, nats.UserInfo("admin", "admin"))
	js, _ := jetstream.New(admin)
	appStream(t, js, "APP")
	kv := twinBucket(t, js)

	nc := connect(t, ns, nats.UserInfo("history", "history"),
		nats.ErrorHandler(func(_ *nats.Conn, _ *nats.Subscription, err error) {
			t.Errorf("history connection: %v", err)
		}))
	f := newFakeStores(t)
	f.set(func(f *fakeStores) { f.metricsDown = true })
	s := startService(t, nc, testConfig(f, "APP"), nil)
	svc, err := s.AddService("1.2.3", "HIST-1")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = svc.Stop() })

	publish(t, js, "temp-probe.TP-1.telemetry", `{"celsius":20}`)
	publish(t, js, "acc.DC-1.evt.door.tap", `{"result":"granted"}`)
	if _, err := kv.Put(context.Background(), "thing.TP-1.firmware", []byte(`"1.0"`)); err != nil {
		t.Fatal(err)
	}
	waitFor(t, "two records", func() bool { _, r := f.written(); return len(r) == 2 })
	waitFor(t, "a second metrics attempt", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.writes["metrics"] >= 2
	})
	f.set(func(f *fakeStores) { f.metricsDown = false })
	waitFor(t, "the sample, once delivered again", func() bool { l, _ := f.written(); return len(l) == 1 })

	if err := js.DeleteConsumer(context.Background(), "APP", ConsumerName); err != nil {
		t.Fatal(err)
	}
	publish(t, js, "temp-probe.TP-1.telemetry", `{"celsius":21}`)
	waitFor(t, "a sample through the new consumer", func() bool {
		l, _ := f.written()
		return len(l) >= 2
	})

	recent := time.Now().Add(-time.Hour).UTC().Format(time.RFC3339)
	for _, rq := range []struct{ subject, body string }{
		{SubjectMetricsQuery, `{"query":"up"}`},
		{SubjectMetricsQueryRange, `{"query":"up","start":"0","end":"60","step":"15"}`},
		{SubjectEventsQuery, `{"query":"*","start":"` + recent + `","limit":1}`},
		{"$SRV.PING.history", ""},
		{"$SRV.INFO.history", ""},
		{"$SRV.STATS.history", ""},
	} {
		m, err := admin.Request(rq.subject, []byte(rq.body), 2*time.Second)
		if err != nil {
			t.Fatalf("%s: %v", rq.subject, err)
		}
		if code := m.Header.Get("Nats-Service-Error-Code"); code != "" {
			t.Errorf("%s: error %s %s", rq.subject, code, m.Header.Get("Nats-Service-Error"))
		}
	}

	// The role does not let the service make a consumer under another name.
	// A second connection, so the expected violation is not reported above.
	quiet := nats.ErrorHandler(func(*nats.Conn, *nats.Subscription, error) {})
	hjs, _ := jetstream.New(connect(t, ns, nats.UserInfo("history", "history"), quiet))
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if _, err := hjs.CreateOrUpdateConsumer(ctx, "APP", jetstream.ConsumerConfig{Durable: "other"}); err == nil {
		t.Error("the role let the service create a consumer named other")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for name, why := range s.streams {
		if why != "" && !strings.Contains(why, "consumer lost") {
			t.Errorf("stream %s: %s", name, why)
		}
	}
}
