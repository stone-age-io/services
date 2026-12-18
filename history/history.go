// Package history keeps an organization's telemetry, events and twin values
// for months, answers queries on them, and serves the inventory for its
// VictoriaMetrics to scrape. See ADR 0010 in platform-docs.
//
// It reads streams with one durable consumer each. The channel of each
// message picks its store: telemetry and numeric twin values go to
// VictoriaMetrics, events and other twin values to VictoriaLogs. A message is
// acknowledged only once its store has accepted it.
package history

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"github.com/stone-age-io/kit/health"
	"github.com/stone-age-io/kit/natsx"
)

// Config is the service's configuration. main fills it from the environment.
type Config struct {
	OrgCode    string   // the org label; an inventory for another organization is refused
	MetricsURL string   // the organization's VictoriaMetrics
	EventsURL  string   // the organization's VictoriaLogs
	Streams    []string // streams to read, in addition to TwinStream
	DropFields []string // field names removed from every record

	BatchSize int           // messages per fetch, and so per write. Default 500.
	BatchWait time.Duration // how long a fetch waits to fill a batch. Default 1s.

	MaxRange      time.Duration // ADR 0006 §4. Default 2160h.
	MaxPoints     int           // Default 11000.
	MaxEvents     int           // the largest events limit. Default 1000.
	QueryTimeout  time.Duration // Default 30s.
	MaxConcurrent int           // Default 4.

	// Not settings: tests shorten them.
	InventoryInterval time.Duration   // Default 1m (ADR 0010 rule 3).
	Redelivery        []time.Duration // the consumers' back-off. Default 30s, 1m, 2m, 5m.
	RetryDelay        time.Duration   // pause after a failed write or bind. Default 5s.
}

func (c Config) withDefaults() (Config, error) {
	var missing []string
	if c.OrgCode == "" {
		missing = append(missing, "OrgCode")
	}
	if c.MetricsURL == "" {
		missing = append(missing, "MetricsURL")
	}
	if c.EventsURL == "" {
		missing = append(missing, "EventsURL")
	}
	if len(missing) > 0 {
		return c, fmt.Errorf("history: %s required", strings.Join(missing, ", "))
	}
	c.MetricsURL = strings.TrimRight(c.MetricsURL, "/")
	c.EventsURL = strings.TrimRight(c.EventsURL, "/")
	def := func(v *time.Duration, d time.Duration) {
		if *v <= 0 {
			*v = d
		}
	}
	defInt := func(v *int, d int) {
		if *v <= 0 {
			*v = d
		}
	}
	defInt(&c.BatchSize, 500)
	def(&c.BatchWait, time.Second)
	def(&c.MaxRange, 2160*time.Hour)
	defInt(&c.MaxPoints, 11000)
	defInt(&c.MaxEvents, 1000)
	def(&c.QueryTimeout, 30*time.Second)
	defInt(&c.MaxConcurrent, 4)
	def(&c.InventoryInterval, time.Minute)
	def(&c.RetryDelay, 5*time.Second)
	if len(c.Redelivery) == 0 {
		c.Redelivery = []time.Duration{30 * time.Second, time.Minute, 2 * time.Minute, 5 * time.Minute}
	}
	streams := []string{TwinStream}
	for _, s := range c.Streams {
		if s != "" && s != TwinStream {
			streams = append(streams, s)
		}
	}
	c.Streams = streams
	return c, nil
}

// Platform is how the service reads its organization's inventory: the kit's
// credskeeper.Keeper, with the session it keeps (ADR 0010 rule 3).
type Platform interface {
	Get(ctx context.Context, path string, out any) error
}

// Service is one history instance.
type Service struct {
	cfg      Config
	log      *slog.Logger
	m        *Metrics
	router   router
	metrics  *metricsStore
	events   *eventsStore
	platform Platform

	// nc is atomic because /api/ready reads it while Start sets it: the HTTP
	// server comes up first.
	nc atomic.Pointer[nats.Conn]
	js jetstream.JetStream

	mu      sync.Mutex
	streams map[string]string // stream -> "" when bound, else why not

	sem chan struct{} // MAX_CONCURRENT

	started  time.Time
	inv      atomic.Pointer[snapshot]
	invErr   atomic.Pointer[string]
	storesUp sync.Map // store name -> bool, so a write failure is logged when it starts and when it ends

	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New checks cfg and fills its defaults.
func New(cfg Config, log *slog.Logger, m *Metrics, platform Platform) (*Service, error) {
	cfg, err := cfg.withDefaults()
	if err != nil {
		return nil, err
	}
	if platform == nil {
		return nil, errors.New("history: a platform is required for the inventory")
	}
	client := &http.Client{}
	s := &Service{
		cfg:      cfg,
		log:      log,
		m:        m,
		router:   newRouter(cfg.OrgCode, cfg.DropFields),
		metrics:  &metricsStore{url: cfg.MetricsURL, http: client},
		events:   &eventsStore{url: cfg.EventsURL, http: client},
		platform: platform,
		streams:  map[string]string{},
		sem:      make(chan struct{}, cfg.MaxConcurrent),
		started:  time.Now(),
	}
	for _, name := range cfg.Streams {
		s.streams[name] = "not bound yet"
	}
	m.ageFn = s.inventoryAge
	return s, nil
}

// Start reads the streams and keeps the inventory current until Stop. It
// returns at once: a stream that does not exist yet is retried, and shows in
// readiness meanwhile.
func (s *Service) Start(nc *nats.Conn) error {
	js, err := jetstream.New(nc)
	if err != nil {
		return err
	}
	s.js = js
	s.nc.Store(nc)
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel
	for _, name := range s.cfg.Streams {
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			s.consume(ctx, name)
		}()
	}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		s.inventoryLoop(ctx)
	}()
	return nil
}

// Stop ends the consumers and the inventory loop and waits for them. A batch
// whose write is cut short is not acknowledged, so it is delivered again.
func (s *Service) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	s.wg.Wait()
}

// RegisterChecks adds the readiness checks for /api/ready.
func (s *Service) RegisterChecks(reg *health.Registry) {
	reg.Register("nats", natsx.Ready(s.nc.Load))
	reg.Register("streams", s.checkStreams)
	reg.Register("metrics_store", s.checkStore("VictoriaMetrics", s.cfg.MetricsURL, s.metrics.probe))
	reg.Register("events_store", s.checkStore("VictoriaLogs", s.cfg.EventsURL, s.events.probe))
	reg.Register("inventory", s.checkInventory)
}

// checkStreams warns rather than fails: the streams that are bound are
// still written, and a missing stream is fixed by creating it.
func (s *Service) checkStreams(context.Context) health.Result {
	s.mu.Lock()
	var bound, unbound []string
	for name, why := range s.streams {
		if why == "" {
			bound = append(bound, name)
		} else {
			unbound = append(unbound, name+": "+why)
		}
	}
	s.mu.Unlock()
	sort.Strings(bound)
	sort.Strings(unbound)
	if len(unbound) > 0 {
		return health.Warn(fmt.Sprintf("reading %d of %d: %s", len(bound), len(bound)+len(unbound), strings.Join(unbound, "; ")),
			"Create the stream, or remove it from STREAMS. The service creates no stream, and retries every few seconds.")
	}
	return health.OK("reading " + strings.Join(bound, ", "))
}

// checkStore probes a store on each readiness request, with a short timeout
// and no cache (ADR 0006 §6).
func (s *Service) checkStore(name, target string, probe func(context.Context) error) health.Func {
	return func(ctx context.Context) health.Result {
		if err := probe(ctx); err != nil {
			return health.Fail(err.Error(), fmt.Sprintf("Check that %s runs at %s. Messages wait in their streams meanwhile, for as long as each stream's max_age.", name, redact(target)))
		}
		return health.OK(redact(target))
	}
}

func (s *Service) setStream(name, why string) {
	s.mu.Lock()
	s.streams[name] = why
	s.mu.Unlock()
}

// storeState logs a store's failures when they start and when they end,
// not once per batch.
func (s *Service) storeState(name string, err error) {
	up := err == nil
	prev, seen := s.storesUp.Swap(name, up)
	if seen && prev.(bool) == up {
		return
	}
	if up {
		if seen {
			s.log.Info("store accepts writes again", "store", name)
		}
		return
	}
	s.log.Warn("store refused a write; its messages will be delivered again", "store", name, "error", err)
}
