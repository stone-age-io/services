package history

import (
	"context"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// A message reaches its store, and is acknowledged only then.
func TestMessagesReachTheirStoreAndAreAcknowledged(t *testing.T) {
	ns := runServer(t, nil)
	nc := connect(t, ns)
	js, _ := jetstream.New(nc)
	appStream(t, js, "APP")
	kv := twinBucket(t, js)
	f := newFakeStores(t)

	publish(t, js, "temp-probe.TP-1.telemetry", `{"ts":"2026-12-18T09:59:30Z","celsius":21.5,"label":"lobby"}`)
	hdr := nats.Header{}
	hdr.Set(nats.MsgIdHdr, "tap-1")
	if _, err := js.PublishMsg(context.Background(), &nats.Msg{Subject: "acc.DC-1.evt.door.tap", Header: hdr,
		Data: []byte(`{"result":"granted","cred":"0x1234"}`)}); err != nil {
		t.Fatal(err)
	}
	publish(t, js, "agents.GW-1.heartbeat", `{"up":1}`)
	if _, err := kv.Put(context.Background(), "thing.TP-1.setpoint", []byte(`22`)); err != nil {
		t.Fatal(err)
	}
	if _, err := kv.Put(context.Background(), "thing.TP-1.firmware", []byte(`"1.4.2"`)); err != nil {
		t.Fatal(err)
	}

	s := startService(t, nc, testConfig(f, "APP"), nil)
	waitFor(t, "two samples and two records", func() bool {
		lines, recs := f.written()
		return len(lines) == 2 && len(recs) == 2
	})
	waitFor(t, "every message acknowledged", func() bool {
		return consumerInfo(t, js, "APP").NumAckPending == 0 && consumerInfo(t, js, "APP").NumPending == 0 &&
			consumerInfo(t, js, TwinStream).NumAckPending == 0 && consumerInfo(t, js, TwinStream).NumPending == 0
	})

	lines, recs := f.written()
	names := map[string]importLine{}
	for _, l := range lines {
		names[l.Metric["__name__"]] = l
	}
	if l := names["thing_celsius"]; l.Values[0] != 21.5 || l.Timestamps[0] != time.Date(2026, 12, 18, 9, 59, 30, 0, time.UTC).UnixMilli() ||
		l.Metric["org"] != "acme" || l.Metric["kind"] != "temp-probe" || l.Metric["thing"] != "TP-1" {
		t.Errorf("thing_celsius: %+v", l)
	}
	if l := names["twin_setpoint"]; l.Values[0] != 22 || l.Metric["thing"] != "TP-1" || l.Metric["org"] != "acme" {
		t.Errorf("twin_setpoint: %+v", l)
	}
	byKind := map[string]map[string]any{}
	for _, r := range recs {
		byKind[r["kind"].(string)] = r
	}
	if r := byKind["acc"]; r["msg_id"] != "tap-1" || r["result"] != "granted" || r["cred"] != nil || r["code"] != "DC-1" {
		t.Errorf("event record: %#v", r)
	}
	if r := byKind["twin"]; r["prop"] != "firmware" || r["value"] != "1.4.2" {
		t.Errorf("twin record: %#v", r)
	}

	if got := testutil.ToFloat64(s.m.messages.WithLabelValues(skipChannel)); got != 1 {
		t.Errorf("skipped_channel = %v, want 1 (the heartbeat)", got)
	}
	if got := testutil.ToFloat64(s.m.messages.WithLabelValues("written_metrics")); got != 2 {
		t.Errorf("written_metrics = %v, want 2", got)
	}
}

// While a store refuses writes nothing of its part is acknowledged, the
// server delivers it again, and it is written once the store is back. The
// other store's part is written and acknowledged meanwhile.
func TestAStoreOutageHoldsOnlyItsOwnMessages(t *testing.T) {
	ns := runServer(t, nil)
	nc := connect(t, ns)
	js, _ := jetstream.New(nc)
	appStream(t, js, "APP")
	twinBucket(t, js)
	f := newFakeStores(t)
	f.set(func(f *fakeStores) { f.metricsDown = true })

	publish(t, js, "temp-probe.TP-1.telemetry", `{"celsius":20}`)
	publish(t, js, "acc.DC-1.evt.door.tap", `{"result":"denied"}`)
	s := startService(t, nc, testConfig(f, "APP"), nil)

	waitFor(t, "the event written while VictoriaMetrics is down", func() bool {
		_, recs := f.written()
		return len(recs) == 1
	})
	waitFor(t, "a second write attempt", func() bool {
		f.mu.Lock()
		defer f.mu.Unlock()
		return f.writes["metrics"] >= 2
	})
	if info := consumerInfo(t, js, "APP"); info.NumAckPending != 1 {
		t.Fatalf("ack pending %d, want 1: the telemetry message waits for VictoriaMetrics", info.NumAckPending)
	}
	if lines, _ := f.written(); len(lines) != 0 {
		t.Fatalf("samples written while down: %+v", lines)
	}
	if testutil.ToFloat64(s.m.writeErrors.WithLabelValues("metrics")) < 1 {
		t.Error("history_write_errors_total{store=metrics} not counted")
	}

	f.set(func(f *fakeStores) { f.metricsDown = false })
	waitFor(t, "the sample written after the outage", func() bool {
		lines, _ := f.written()
		return len(lines) == 1
	})
	waitFor(t, "the telemetry message acknowledged", func() bool {
		return consumerInfo(t, js, "APP").NumAckPending == 0
	})
	if _, recs := f.written(); len(recs) != 1 {
		t.Errorf("the event was written %d times, want once", len(recs))
	}
}

// The service creates no stream. A stream named in STREAMS that does not
// exist shows in readiness, and is read once someone creates it.
func TestAMissingStreamIsReadOnceItExists(t *testing.T) {
	ns := runServer(t, nil)
	nc := connect(t, ns)
	js, _ := jetstream.New(nc)
	twinBucket(t, js)
	f := newFakeStores(t)
	s := startService(t, nc, testConfig(f, "LATER"), nil)

	waitFor(t, "the twin stream bound", func() bool {
		s.mu.Lock()
		defer s.mu.Unlock()
		return s.streams[TwinStream] == "" && s.streams["LATER"] == "no such stream"
	})
	if r := s.checkStreams(context.Background()); r.State != "warn" {
		t.Errorf("streams check %+v, want warn", r)
	}
	if _, err := js.Stream(context.Background(), "LATER"); err == nil {
		t.Fatal("the service created the stream")
	}

	appStream(t, js, "LATER")
	publish(t, js, "temp-probe.TP-1.telemetry", `{"celsius":20}`)
	waitFor(t, "the sample from the new stream", func() bool {
		lines, _ := f.written()
		return len(lines) == 1
	})
	if r := s.checkStreams(context.Background()); r.State != "ok" {
		t.Errorf("streams check %+v, want ok", r)
	}
}

// A deleted consumer is made again, and reading goes on from where the
// stream is.
func TestADeletedConsumerIsMadeAgain(t *testing.T) {
	ns := runServer(t, nil)
	nc := connect(t, ns)
	js, _ := jetstream.New(nc)
	appStream(t, js, "APP")
	twinBucket(t, js)
	f := newFakeStores(t)
	startService(t, nc, testConfig(f, "APP"), nil)

	publish(t, js, "temp-probe.TP-1.telemetry", `{"celsius":1}`)
	waitFor(t, "the first sample", func() bool { l, _ := f.written(); return len(l) == 1 })
	if err := js.DeleteConsumer(context.Background(), "APP", ConsumerName); err != nil {
		t.Fatal(err)
	}
	publish(t, js, "temp-probe.TP-1.telemetry", `{"celsius":2}`)
	// The new consumer starts at the stream's first message, so the first
	// sample is written again. VictoriaMetrics keeps one sample per series
	// and timestamp, so the repeat changes nothing stored.
	waitFor(t, "the sample after the delete", func() bool {
		l, _ := f.written()
		for _, x := range l {
			if x.Values[0] == 2 {
				return true
			}
		}
		return false
	})
}
