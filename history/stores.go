package history

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Each store is one writer and one reader, with no interface between them
// and the service. A second database for the same job would be a second
// pair, and the interface comes then (ADR 0010 rule 3).

// writeTimeout bounds one batch write. It stays under the first redelivery
// delay, so a slow write that succeeds is never redelivered while it runs.
const writeTimeout = 20 * time.Second

// probeTimeout bounds a readiness probe (ADR 0006 §6).
const probeTimeout = 2 * time.Second

// metricsStore is the organization's VictoriaMetrics.
type metricsStore struct {
	url  string
	http *http.Client
}

// eventsStore is the organization's VictoriaLogs.
type eventsStore struct {
	url  string
	http *http.Client
}

// importLine is one line of VictoriaMetrics' JSON import format.
type importLine struct {
	Metric     map[string]string `json:"metric"`
	Values     []float64         `json:"values"`
	Timestamps []int64           `json:"timestamps"`
}

// write sends samples through /api/v1/import, one line each.
func (m *metricsStore) write(ctx context.Context, samples []sample) error {
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, s := range samples {
		metric := make(map[string]string, len(s.Labels)+1)
		for k, v := range s.Labels {
			metric[k] = v
		}
		metric["__name__"] = s.Name
		if err := enc.Encode(importLine{Metric: metric, Values: []float64{s.Value}, Timestamps: []int64{s.Time.UnixMilli()}}); err != nil {
			return err
		}
	}
	return post(ctx, m.http, m.url+"/api/v1/import", &body)
}

// write sends records through /insert/jsonline. kind and code are the
// stream fields (ADR 0010 rule 2).
func (e *eventsStore) write(ctx context.Context, records []map[string]any) error {
	var body bytes.Buffer
	enc := json.NewEncoder(&body)
	for _, r := range records {
		if err := enc.Encode(r); err != nil {
			return err
		}
	}
	return post(ctx, e.http, e.url+"/insert/jsonline?_stream_fields=kind,code", &body)
}

func post(ctx context.Context, c *http.Client, target string, body io.Reader) error {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/stream+json")
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return fmt.Errorf("%s answered %d: %s", redact(target), resp.StatusCode, strings.TrimSpace(string(msg)))
	}
	return nil
}

// answer is a backend's reply to a query. body holds at most limit+1 bytes,
// so a reply too large for NATS is detected without reading all of it.
type answer struct {
	status int
	body   []byte
}

// query sends a Prometheus API query: path is /api/v1/query or
// /api/v1/query_range.
func (m *metricsStore) query(ctx context.Context, path string, form url.Values, limit int64) (answer, error) {
	return postForm(ctx, m.http, m.url+path, form, limit)
}

// query sends a LogsQL query to /select/logsql/query.
func (e *eventsStore) query(ctx context.Context, form url.Values, limit int64) (answer, error) {
	return postForm(ctx, e.http, e.url+"/select/logsql/query", form, limit)
}

func postForm(ctx context.Context, c *http.Client, target string, form url.Values, limit int64) (answer, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, strings.NewReader(form.Encode()))
	if err != nil {
		return answer{}, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.Do(req)
	if err != nil {
		return answer{}, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil {
		return answer{}, err
	}
	return answer{status: resp.StatusCode, body: body}, nil
}

// probe runs the query 1, which works on any Prometheus-compatible backend
// (ADR 0006 §6).
func (m *metricsStore) probe(ctx context.Context) error {
	return get(ctx, m.http, m.url+"/api/v1/query?query=1")
}

// probe asks VictoriaLogs for its health endpoint.
func (e *eventsStore) probe(ctx context.Context) error {
	return get(ctx, e.http, e.url+"/health")
}

func get(ctx context.Context, c *http.Client, target string) error {
	ctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s answered %d", redact(target), resp.StatusCode)
	}
	return nil
}

// redact drops a password from a URL before it reaches an error or a log.
func redact(target string) string {
	u, err := url.Parse(target)
	if err != nil {
		return "the store"
	}
	return u.Redacted()
}
