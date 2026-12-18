package history

import (
	"encoding/json"
	"strings"
	"time"

	"github.com/nats-io/nats.go"
)

// TwinStream is the stream behind the twin KV bucket. The service reads it on
// every start, in addition to STREAMS (ADR 0010 rule 2).
const TwinStream = "KV_twin"

// twinPrefix starts every subject in TwinStream: $KV.twin.{thing|location}.{code}.{prop}.
const twinPrefix = "$KV.twin."

// The two channels of ADR 0008 rule 2 that have a store. heartbeat and cmd
// have none, and neither has any other channel.
const (
	channelTelemetry = "telemetry"
	channelEvt       = "evt"
)

// store is where a message goes: exactly one store, or none.
type store int

const (
	storeNone store = iota
	storeMetrics
	storeEvents
)

// Why a message is stored nowhere. Each is an outcome of
// history_messages_total, so the list is fixed.
const (
	skipChannel    = "skipped_channel"    // token 2 is neither telemetry nor evt
	skipNotObject  = "skipped_not_object" // telemetry whose payload is not a JSON object
	skipNoNumbers  = "skipped_no_numbers" // telemetry with no number or boolean field
	skipTwinKey    = "skipped_twin_key"   // a twin key that is not thing.{code}.{prop} or location.{code}.{prop}
	skipTwinDelete = "skipped_twin_delete"
	skipDropped    = "skipped_dropped" // a twin property named in DROP_FIELDS
)

// sample is one VictoriaMetrics sample.
type sample struct {
	Name   string
	Labels map[string]string // without __name__
	Value  float64
	Time   time.Time
}

// routed is what one message becomes.
type routed struct {
	store   store
	skip    string // the reason, when store is storeNone
	samples []sample
	record  map[string]any
}

// reserved are the record fields the service sets on an event. A payload
// field with one of these names is kept as payload.<name>, so it is neither
// lost nor mistaken for the service's own.
var reserved = map[string]bool{
	"_time": true, "_msg": true, "_stream": true, "_stream_id": true,
	"org": true, "kind": true, "code": true, "subject": true, "msg_id": true,
}

// router applies ADR 0010 rule 2 to one message. It holds no state and does
// no I/O, so every rule is tested without a server.
type router struct {
	org  string
	drop map[string]bool
}

func newRouter(org string, drop []string) router {
	r := router{org: org, drop: map[string]bool{}}
	for _, f := range drop {
		r.drop[f] = true
	}
	return r
}

// route decides where a message goes. stored is the time JetStream stored
// it, used when the payload has no usable ts.
func (r router) route(subject string, hdr nats.Header, data []byte, stored time.Time) routed {
	if strings.HasPrefix(subject, twinPrefix) {
		return r.twin(subject, hdr, data, stored)
	}
	tokens := strings.Split(subject, ".")
	if len(tokens) < 3 {
		return routed{skip: skipChannel}
	}
	kind, code := tokens[0], tokens[1]
	switch tokens[2] {
	case channelTelemetry:
		return r.telemetry(kind, code, data, stored)
	case channelEvt:
		return routed{store: storeEvents, record: r.event(subject, kind, code, hdr, data, stored)}
	default:
		return routed{skip: skipChannel}
	}
}

// telemetry turns each top-level number of the payload into a sample, and
// each boolean into 1 or 0. Text, arrays and nested objects are skipped: a
// text field never becomes a label, because nothing bounds it.
func (r router) telemetry(kind, code string, data []byte, stored time.Time) routed {
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return routed{skip: skipNotObject}
	}
	at := timeOf(obj, stored)
	var out []sample
	for field, v := range obj {
		if field == "ts" || r.drop[field] {
			continue
		}
		value, ok := number(v)
		if !ok {
			continue
		}
		out = append(out, sample{
			Name:   "thing_" + metricName(field),
			Labels: map[string]string{"org": r.org, "kind": kind, "thing": code},
			Value:  value,
			Time:   at,
		})
	}
	if len(out) == 0 {
		return routed{skip: skipNoNumbers}
	}
	return routed{store: storeMetrics, samples: out}
}

// twin handles a write to the twin bucket. A number or a boolean is a sample
// of twin_<prop>. Any other value is an event record with prop and value, so
// a status or a firmware version keeps a list of its changes. The time is
// when the bucket stored the write: a KV value need not carry ts.
func (r router) twin(subject string, hdr nats.Header, data []byte, stored time.Time) routed {
	if op := hdr.Get("KV-Operation"); op == "DEL" || op == "PURGE" {
		return routed{skip: skipTwinDelete}
	}
	key := strings.SplitN(strings.TrimPrefix(subject, twinPrefix), ".", 3)
	if len(key) != 3 || (key[0] != "thing" && key[0] != "location") || key[1] == "" || key[2] == "" {
		return routed{skip: skipTwinKey}
	}
	scope, code, prop := key[0], key[1], key[2]
	if r.drop[prop] {
		return routed{skip: skipDropped}
	}

	var v any
	if err := json.Unmarshal(data, &v); err != nil {
		v = string(data) // not JSON: kept as text
	}
	if value, ok := number(v); ok {
		return routed{store: storeMetrics, samples: []sample{{
			Name:   "twin_" + metricName(prop),
			Labels: map[string]string{"org": r.org, scope: code},
			Value:  value,
			Time:   stored,
		}}}
	}
	r.dropFields(v)
	return routed{store: storeEvents, record: map[string]any{
		"_time":   stored.UTC().Format(time.RFC3339Nano),
		"_msg":    subject,
		"subject": subject,
		"org":     r.org,
		"kind":    "twin",
		"code":    code,
		scope:     code,
		"prop":    prop,
		"value":   v,
	}}
}

// event is the record VictoriaLogs stores for an evt message: the payload as
// it came, minus DROP_FIELDS at any depth, plus the service's own fields. A
// body that is not a JSON object is kept whole as raw.
func (r router) event(subject, kind, code string, hdr nats.Header, data []byte, stored time.Time) map[string]any {
	rec := map[string]any{}
	at := stored
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err == nil && obj != nil {
		r.dropFields(obj)
		at = timeOf(obj, stored)
		for k, v := range obj {
			if reserved[k] {
				k = "payload." + k
			}
			rec[k] = v
		}
	} else {
		rec["raw"] = string(data)
	}
	rec["_time"] = at.UTC().Format(time.RFC3339Nano)
	rec["_msg"] = subject
	rec["subject"] = subject
	rec["org"] = r.org
	rec["kind"] = kind
	rec["code"] = code
	if id := hdr.Get(nats.MsgIdHdr); id != "" {
		rec["msg_id"] = id
	}
	return rec
}

// dropFields removes every field named in DROP_FIELDS from v, at any depth.
func (r router) dropFields(v any) {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			if r.drop[k] {
				delete(x, k)
				continue
			}
			r.dropFields(child)
		}
	case []any:
		for _, child := range x {
			r.dropFields(child)
		}
	}
}

// timeOf is the payload's ts, an RFC 3339 string (Message Design), or
// stored when ts is missing or unreadable.
func timeOf(obj map[string]any, stored time.Time) time.Time {
	if s, ok := obj["ts"].(string); ok {
		if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
			return t
		}
	}
	return stored
}

// number is a JSON number as itself, and a boolean as 1 or 0.
func number(v any) (float64, bool) {
	switch x := v.(type) {
	case float64:
		return x, true
	case bool:
		if x {
			return 1, true
		}
		return 0, true
	}
	return 0, false
}

// metricName turns a field or property name into the part of a metric name
// after its prefix. Each character outside [A-Za-z0-9_] becomes _, colons
// too: Prometheus keeps them for recording rules.
func metricName(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for _, c := range s {
		if c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') {
			b.WriteRune(c)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}
