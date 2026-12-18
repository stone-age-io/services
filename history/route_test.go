package history

import (
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/nats-io/nats.go"
)

var (
	stored = time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	ts     = time.Date(2026, 12, 18, 9, 59, 30, 0, time.UTC)
)

func testRouter() router { return newRouter("acme", []string{"cred"}) }

func sortSamples(s []sample) []sample {
	sort.Slice(s, func(i, j int) bool { return s[i].Name < s[j].Name })
	return s
}

func TestTelemetryNumbersAndBooleans(t *testing.T) {
	r := testRouter().route("temp-probe.TP-001.telemetry.climate", nil,
		[]byte(`{"ts":"2026-12-18T09:59:30Z","celsius":21.5,"door.open":true,"fan":false,"label":"lobby","nested":{"a":1},"list":[1,2],"cred":1234}`), stored)
	if r.store != storeMetrics {
		t.Fatalf("store %v skip %q, want metrics", r.store, r.skip)
	}
	labels := map[string]string{"org": "acme", "kind": "temp-probe", "thing": "TP-001"}
	want := []sample{
		{Name: "thing_celsius", Labels: labels, Value: 21.5, Time: ts},
		{Name: "thing_door_open", Labels: labels, Value: 1, Time: ts},
		{Name: "thing_fan", Labels: labels, Value: 0, Time: ts},
	}
	// Text, the nested object, the array, ts itself and the dropped cred are not samples.
	if got := sortSamples(r.samples); !reflect.DeepEqual(got, want) {
		t.Fatalf("samples\n got %+v\nwant %+v", got, want)
	}
}

func TestTelemetryWithoutTsUsesTheStoredTime(t *testing.T) {
	for _, body := range []string{`{"celsius":1}`, `{"celsius":1,"ts":"yesterday"}`, `{"celsius":1,"ts":1734515970}`} {
		r := testRouter().route("t.TP-1.telemetry", nil, []byte(body), stored)
		if len(r.samples) != 1 || !r.samples[0].Time.Equal(stored) {
			t.Errorf("%s: samples %+v, want one at the stored time", body, r.samples)
		}
	}
}

func TestTelemetryThatIsNotStored(t *testing.T) {
	for _, tc := range []struct{ body, skip string }{
		{`not json`, skipNotObject},
		{`[1,2]`, skipNotObject},
		{`42`, skipNotObject},
		{`null`, skipNotObject},
		{`{"label":"x","ts":"2026-12-18T09:59:30Z"}`, skipNoNumbers},
		{`{"cred":5}`, skipNoNumbers},
	} {
		r := testRouter().route("t.TP-1.telemetry.x", nil, []byte(tc.body), stored)
		if r.store != storeNone || r.skip != tc.skip {
			t.Errorf("%s: store %v skip %q, want skip %q", tc.body, r.store, r.skip, tc.skip)
		}
	}
}

func TestOtherChannelsAreSkipped(t *testing.T) {
	for _, subject := range []string{
		"agents.GW-1.heartbeat", "watchdog.WD-1.cmd.status", "kiosk.K-1.sighting.x", "short.subject", "one",
	} {
		r := testRouter().route(subject, nil, []byte(`{"v":1}`), stored)
		if r.store != storeNone || r.skip != skipChannel {
			t.Errorf("%s: store %v skip %q, want %q", subject, r.store, r.skip, skipChannel)
		}
	}
}

func TestEventRecord(t *testing.T) {
	hdr := nats.Header{}
	hdr.Set(nats.MsgIdHdr, "evt-77")
	r := testRouter().route("acc.KC-DC1.evt.door.TP-9.tap", hdr,
		[]byte(`{"ts":"2026-12-18T09:59:30Z","result":"denied","reason":"schedule","cred":"0x1234","card":{"cred":"x","format":"h10301"},"readers":[{"cred":"y","id":2}],"kind":"payload kind","subject":"theirs"}`), stored)
	if r.store != storeEvents {
		t.Fatalf("store %v skip %q, want events", r.store, r.skip)
	}
	want := map[string]any{
		"_time": "2026-12-18T09:59:30Z", "_msg": "acc.KC-DC1.evt.door.TP-9.tap",
		"subject": "acc.KC-DC1.evt.door.TP-9.tap", "org": "acme", "kind": "acc", "code": "KC-DC1", "msg_id": "evt-77",
		"ts": "2026-12-18T09:59:30Z", "result": "denied", "reason": "schedule",
		"card":         map[string]any{"format": "h10301"},
		"readers":      []any{map[string]any{"id": float64(2)}},
		"payload.kind": "payload kind", "payload.subject": "theirs",
	}
	if !reflect.DeepEqual(r.record, want) {
		t.Fatalf("record\n got %#v\nwant %#v", r.record, want)
	}
}

func TestEventThatIsNotAJSONObjectIsKeptAsRaw(t *testing.T) {
	for _, body := range []string{"plain text", "[1,2]", "null", ""} {
		r := testRouter().route("kiosk.K-1.evt.punch", nil, []byte(body), stored)
		if r.store != storeEvents || r.record["raw"] != body || r.record["_time"] != "2026-12-18T10:00:00Z" {
			t.Errorf("%q: %+v, want raw kept at the stored time", body, r.record)
		}
		if _, ok := r.record["msg_id"]; ok {
			t.Errorf("%q: msg_id set with no Nats-Msg-Id header", body)
		}
	}
}

func TestTwinNumberIsASample(t *testing.T) {
	for _, tc := range []struct {
		subject, body string
		want          sample
	}{
		{"$KV.twin.thing.TP-001.celsius", `21.5`, sample{Name: "twin_celsius", Labels: map[string]string{"org": "acme", "thing": "TP-001"}, Value: 21.5, Time: stored}},
		{"$KV.twin.location.RM-1.occupied", `true`, sample{Name: "twin_occupied", Labels: map[string]string{"org": "acme", "location": "RM-1"}, Value: 1, Time: stored}},
		{"$KV.twin.thing.TP-001.temp.inside", `-3`, sample{Name: "twin_temp_inside", Labels: map[string]string{"org": "acme", "thing": "TP-001"}, Value: -3, Time: stored}},
	} {
		r := testRouter().route(tc.subject, nil, []byte(tc.body), stored)
		if r.store != storeMetrics || len(r.samples) != 1 || !reflect.DeepEqual(r.samples[0], tc.want) {
			t.Errorf("%s = %s: %+v, want %+v", tc.subject, tc.body, r, tc.want)
		}
	}
}

func TestTwinTextIsARecordOfTheChange(t *testing.T) {
	r := testRouter().route("$KV.twin.thing.TP-001.firmware", nil, []byte(`"1.4.2"`), stored)
	want := map[string]any{
		"_time": "2026-12-18T10:00:00Z", "_msg": "$KV.twin.thing.TP-001.firmware", "subject": "$KV.twin.thing.TP-001.firmware",
		"org": "acme", "kind": "twin", "code": "TP-001", "thing": "TP-001", "prop": "firmware", "value": "1.4.2",
	}
	if r.store != storeEvents || !reflect.DeepEqual(r.record, want) {
		t.Fatalf("got %v %#v\nwant %#v", r.store, r.record, want)
	}

	// An object keeps its shape, minus dropped fields. A value that is not
	// JSON is kept as text.
	r = testRouter().route("$KV.twin.location.RM-1.reader", nil, []byte(`{"state":"ok","cred":"x"}`), stored)
	if v, _ := r.record["value"].(map[string]any); r.store != storeEvents || !reflect.DeepEqual(v, map[string]any{"state": "ok"}) || r.record["location"] != "RM-1" {
		t.Errorf("object value: %#v", r.record)
	}
	r = testRouter().route("$KV.twin.thing.TP-1.mode", nil, []byte(`auto`), stored)
	if r.store != storeEvents || r.record["value"] != "auto" {
		t.Errorf("non-JSON value: %#v", r.record)
	}
}

func TestTwinWritesThatAreNotStored(t *testing.T) {
	del := nats.Header{}
	del.Set("KV-Operation", "DEL")
	purge := nats.Header{}
	purge.Set("KV-Operation", "PURGE")
	for _, tc := range []struct {
		subject string
		hdr     nats.Header
		skip    string
	}{
		{"$KV.twin.thing.TP-1.celsius", del, skipTwinDelete},
		{"$KV.twin.thing.TP-1.celsius", purge, skipTwinDelete},
		{"$KV.twin.site.S-1.celsius", nil, skipTwinKey},
		{"$KV.twin.thing.TP-1", nil, skipTwinKey},
		{"$KV.twin.thing.TP-1.cred", nil, skipDropped},
	} {
		r := testRouter().route(tc.subject, tc.hdr, []byte(`1`), stored)
		if r.store != storeNone || r.skip != tc.skip {
			t.Errorf("%s %v: store %v skip %q, want %q", tc.subject, tc.hdr, r.store, r.skip, tc.skip)
		}
	}
}

func TestMetricName(t *testing.T) {
	for in, want := range map[string]string{
		"celsius": "celsius", "Door_Open2": "Door_Open2", "a.b-c d": "a_b_c_d", "rate:5m": "rate_5m", "größe": "gr__e",
	} {
		if got := metricName(in); got != want {
			t.Errorf("metricName(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestEmptyDropListKeepsEverything(t *testing.T) {
	r := newRouter("acme", nil).route("acc.S-1.evt.tap", nil, []byte(`{"cred":"0x1"}`), stored)
	if r.record["cred"] != "0x1" {
		t.Fatalf("cred dropped with an empty DROP_FIELDS: %#v", r.record)
	}
}
