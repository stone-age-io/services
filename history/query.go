package history

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/nats-io/nats.go/micro"

	"github.com/stone-age-io/kit/codes"
	"github.com/stone-age-io/kit/subjects"
)

// The endpoints, under CommandPrefix(code).
const (
	EndpointMetricsQuery      = "metrics.query"
	EndpointMetricsQueryRange = "metrics.query_range"
	EndpointEventsQuery       = "events.query"
)

// CommandPrefix is the subject the endpoints sit under for the instance with
// Thing code code: history.{code}.cmd, the shape of ADR 0008 rule 1 with the
// Thing code as the one scope token, as the watchdog's watchdog.{code}.cmd and
// the Agent's agents.{code}.cmd. An account still runs one history service; a
// second instance with the same code joins the same queue group.
func CommandPrefix(code string) (string, error) {
	if !codes.Valid(code) {
		return "", fmt.Errorf("thing code %q is not a valid code", code)
	}
	return subjects.Join("history", code, subjects.Cmd)
}

// AddService registers the service as a NATS micro service with its three
// query endpoints. code is this instance's Thing code: the metadata carries
// it as "code", the key the console joins a running service to its Thing on
// (ADR 0008 rule 4).
func (s *Service) AddService(version, code string) (micro.Service, error) {
	if code == "" {
		return nil, errors.New("history: a service needs its Thing code (ADR 0008 rule 4)")
	}
	prefix, err := CommandPrefix(code)
	if err != nil {
		return nil, fmt.Errorf("history: %w", err)
	}
	if s.nc.Load() == nil {
		return nil, errors.New("history: AddService before Start")
	}
	svc, err := micro.AddService(s.nc.Load(), micro.Config{
		Name:        "history",
		Version:     version,
		Description: "Keeps the organization's telemetry, events and twin values, and answers queries on them",
		Metadata:    map[string]string{"version": version, "code": code},
	})
	if err != nil {
		return nil, err
	}
	for _, e := range []struct {
		name, subject string
		fn            func(context.Context, []byte) reply
	}{
		{"metrics_query", EndpointMetricsQuery, s.metricsQuery},
		{"metrics_query_range", EndpointMetricsQueryRange, s.metricsQueryRange},
		{"events_query", EndpointEventsQuery, s.eventsQuery},
	} {
		if err := svc.AddEndpoint(e.name, s.limited(e.name, e.fn), micro.WithEndpointSubject(prefix+"."+e.subject)); err != nil {
			_ = svc.Stop()
			return nil, err
		}
	}
	return svc, nil
}

// reply is an endpoint's answer: the backend's body, or an error.
type reply struct {
	body    []byte
	code    string // micro error code; empty on success
	desc    string
	data    []byte // the backend's error body, if any
	outcome string // for history_requests_total
}

func ok(body []byte) reply { return reply{body: body, outcome: "ok"} }

func fail(code, outcome, format string, args ...any) reply {
	return reply{code: code, outcome: outcome, desc: fmt.Sprintf(format, args...)}
}

// limited runs each request in its own goroutine, at most MAX_CONCURRENT at
// once. A micro endpoint handles its requests one at a time, so without this
// one slow query would hold up every chart in the account. A request beyond
// the limit is refused at once rather than queued (ADR 0006 §4).
func (s *Service) limited(endpoint string, fn func(context.Context, []byte) reply) micro.HandlerFunc {
	return func(req micro.Request) {
		select {
		case s.sem <- struct{}{}:
		default:
			s.m.requests.WithLabelValues(endpoint, "busy").Inc()
			_ = req.Error("503", fmt.Sprintf("busy: %d queries are already running (MAX_CONCURRENT); try again", s.cfg.MaxConcurrent), nil)
			return
		}
		go func() {
			defer func() { <-s.sem }()
			start := time.Now()
			ctx, cancel := context.WithTimeout(context.Background(), s.cfg.QueryTimeout)
			r := fn(ctx, req.Data())
			cancel()
			s.m.requests.WithLabelValues(endpoint, r.outcome).Inc()
			s.m.requestDuration.WithLabelValues(endpoint).Observe(time.Since(start).Seconds())
			if r.code != "" {
				_ = req.Error(r.code, oneLine(r.desc), truncate(r.data, 16<<10))
				return
			}
			_ = req.Respond(r.body)
		}()
	}
}

// param is a request field. The fields are the backend's query parameters
// as JSON strings (ADR 0006 §3). A number is taken as its text, so
// {"time": 1734515970} works as well as {"time": "1734515970"}.
type param string

func (p *param) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		return nil
	}
	if len(b) > 0 && b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*p = param(s)
		return nil
	}
	var n json.Number
	if err := json.Unmarshal(b, &n); err != nil {
		return errors.New("must be a string or a number")
	}
	*p = param(n.String())
	return nil
}

type metricsRequest struct {
	Query param `json:"query"`
	Time  param `json:"time"`
	Start param `json:"start"`
	End   param `json:"end"`
	Step  param `json:"step"`
}

type eventsRequest struct {
	Query param `json:"query"`
	Start param `json:"start"`
	End   param `json:"end"`
	Limit param `json:"limit"`
}

func decode(data []byte, v any) error {
	if err := json.Unmarshal(data, v); err != nil {
		return fmt.Errorf("invalid request JSON: %v", err)
	}
	return nil
}

func (s *Service) metricsQuery(ctx context.Context, data []byte) reply {
	var r metricsRequest
	if err := decode(data, &r); err != nil {
		return fail("400", "bad_request", "%v", err)
	}
	if r.Query == "" {
		return fail("400", "bad_request", "query is required")
	}
	form := url.Values{"query": {string(r.Query)}, "timeout": {s.cfg.QueryTimeout.String()}}
	if r.Time != "" {
		if _, err := parseTime(string(r.Time)); err != nil {
			return fail("400", "bad_request", "time: %v", err)
		}
		form.Set("time", string(r.Time))
	}
	return s.forward(ctx, "VictoriaMetrics", func(limit int64) (answer, error) {
		return s.metrics.query(ctx, "/api/v1/query", form, limit)
	})
}

func (s *Service) metricsQueryRange(ctx context.Context, data []byte) reply {
	var r metricsRequest
	if err := decode(data, &r); err != nil {
		return fail("400", "bad_request", "%v", err)
	}
	if r.Query == "" || r.Start == "" || r.End == "" || r.Step == "" {
		return fail("400", "bad_request", "query, start, end and step are required")
	}
	start, err := parseTime(string(r.Start))
	if err != nil {
		return fail("400", "bad_request", "start: %v", err)
	}
	end, err := parseTime(string(r.End))
	if err != nil {
		return fail("400", "bad_request", "end: %v", err)
	}
	step, err := parseStep(string(r.Step))
	if err != nil {
		return fail("400", "bad_request", "step: %v", err)
	}
	if end.Before(start) {
		return fail("400", "bad_request", "end is before start")
	}
	span := end.Sub(start)
	if span > s.cfg.MaxRange {
		return fail("422", "over_limit", "the range is %s, over MAX_RANGE (%s)", span, s.cfg.MaxRange)
	}
	if points := span / step; int64(points) > int64(s.cfg.MaxPoints) {
		return fail("422", "over_limit", "the range and step give %d points per series, over MAX_POINTS (%d); raise the step", points, s.cfg.MaxPoints)
	}
	form := url.Values{
		"query": {string(r.Query)}, "start": {string(r.Start)}, "end": {string(r.End)},
		"step": {string(r.Step)}, "timeout": {s.cfg.QueryTimeout.String()},
	}
	return s.forward(ctx, "VictoriaMetrics", func(limit int64) (answer, error) {
		return s.metrics.query(ctx, "/api/v1/query_range", form, limit)
	})
}

// eventsQuery passes LogsQL through. limit is required and has a maximum,
// and start is required so the range has one too.
func (s *Service) eventsQuery(ctx context.Context, data []byte) reply {
	var r eventsRequest
	if err := decode(data, &r); err != nil {
		return fail("400", "bad_request", "%v", err)
	}
	if r.Query == "" || r.Start == "" || r.Limit == "" {
		return fail("400", "bad_request", "query, start and limit are required")
	}
	limit, err := strconv.Atoi(string(r.Limit))
	if err != nil || limit < 1 {
		return fail("400", "bad_request", "limit must be a whole number of 1 or more")
	}
	if limit > s.cfg.MaxEvents {
		return fail("422", "over_limit", "limit %d is over MAX_EVENTS (%d)", limit, s.cfg.MaxEvents)
	}
	start, err := parseTime(string(r.Start))
	if err != nil {
		return fail("400", "bad_request", "start: %v", err)
	}
	end := time.Now()
	if r.End != "" {
		if end, err = parseTime(string(r.End)); err != nil {
			return fail("400", "bad_request", "end: %v", err)
		}
	}
	if end.Before(start) {
		return fail("400", "bad_request", "end is before start")
	}
	if span := end.Sub(start); span > s.cfg.MaxRange {
		return fail("422", "over_limit", "the range is %s, over MAX_RANGE (%s)", span, s.cfg.MaxRange)
	}
	form := url.Values{"query": {string(r.Query)}, "start": {string(r.Start)}, "limit": {strconv.Itoa(limit)}}
	if r.End != "" {
		form.Set("end", string(r.End))
	}
	return s.forward(ctx, "VictoriaLogs", func(lim int64) (answer, error) {
		return s.events.query(ctx, form, lim)
	})
}

// forward runs the backend call and turns its answer into a reply. A body
// larger than the NATS payload limit is refused, never cut short, because a
// cut-off result looks like real data (ADR 0006 §4).
func (s *Service) forward(ctx context.Context, backend string, call func(limit int64) (answer, error)) reply {
	limit := s.nc.Load().MaxPayload()
	a, err := call(limit)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded) {
			return fail("504", "timeout", "the query took longer than QUERY_TIMEOUT (%s)", s.cfg.QueryTimeout)
		}
		return fail("503", "unavailable", "%s did not answer: %v", backend, err)
	}
	switch {
	case a.status >= 200 && a.status <= 299:
		if int64(len(a.body)) > limit {
			return fail("413", "too_large", "the result is over the NATS payload limit (%d bytes); narrow the query, raise the step or lower the limit", limit)
		}
		return ok(a.body)
	case a.status >= 400 && a.status <= 499:
		r := fail("400", "bad_request", "%s refused the query (%d)", backend, a.status)
		r.data = a.body
		return r
	default:
		r := fail("503", "unavailable", "%s answered %d", backend, a.status)
		r.data = a.body
		return r
	}
}

// parseTime reads RFC 3339 or Unix seconds, the two forms the Prometheus API
// takes.
func parseTime(s string) (time.Time, error) {
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return time.Time{}, errors.New("not a time")
		}
		sec, frac := math.Modf(f)
		return time.Unix(int64(sec), int64(frac*1e9)), nil
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, fmt.Errorf("%q is neither RFC 3339 nor Unix seconds", s)
	}
	return t, nil
}

// parseStep reads a duration (60s, 5m, 1h, 1d, 1w) or a number of seconds.
func parseStep(s string) (time.Duration, error) {
	var d time.Duration
	if f, err := strconv.ParseFloat(s, 64); err == nil {
		d = time.Duration(f * float64(time.Second))
	} else if n, unit := strings.TrimRight(s, "dw"), strings.TrimLeft(s, "0123456789"); (unit == "d" || unit == "w") && n != "" {
		days, _ := strconv.Atoi(n)
		d = time.Duration(days) * 24 * time.Hour
		if unit == "w" {
			d *= 7
		}
	} else if d, err = time.ParseDuration(s); err != nil {
		return 0, fmt.Errorf("%q is not a duration such as 60s or 5m, or a number of seconds", s)
	}
	if d <= 0 {
		return 0, errors.New("must be more than zero")
	}
	return d, nil
}

func oneLine(s string) string { return strings.NewReplacer("\r", " ", "\n", " ").Replace(s) }

func truncate(b []byte, n int) []byte {
	if len(b) > n {
		return b[:n]
	}
	return b
}
