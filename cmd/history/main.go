// Command history keeps an organization's telemetry, events and twin values
// in its VictoriaMetrics and VictoriaLogs, answers queries on them over NATS,
// and serves the inventory for VictoriaMetrics to scrape. It is configured by
// environment variables only; see docs/history.md.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"regexp"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/stone-age-io/kit/codes"
	"github.com/stone-age-io/kit/credskeeper"
	"github.com/stone-age-io/kit/health"
	"github.com/stone-age-io/kit/natsx"

	"github.com/stone-age-io/services/history"
	"github.com/stone-age-io/services/internal/keeperdirs"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "0.0.0-dev"

// orgCode is the platform's pattern for organizations.code.
var orgCode = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{1,30}$`)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil)).With("service", "history")
	if err := run(log); err != nil {
		log.Error("exiting", "error", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg, err := configFromEnv(os.Getenv, os.LookupEnv)
	if err != nil {
		return err
	}
	natsURL := env("NATS_URL", "nats://localhost:4222")
	httpAddr := env("HTTP_ADDR", ":8080")
	thingCode := os.Getenv("THING_CODE")
	if thingCode == "" || !codes.Valid(thingCode) {
		return fmt.Errorf("THING_CODE is required, and must be a valid code: the code of the history service's Thing, which links the process to its Thing (got %q)", thingCode)
	}

	// The keeper is required: the inventory call uses its session (ADR 0010
	// rule 3), and it keeps the creds file current (ADR 0009).
	kcfg, err := credskeeper.ConfigFromEnv(os.Getenv)
	if err != nil {
		return fmt.Errorf("%w (the history service reads its inventory from the platform as its Thing)", err)
	}
	if err := keeperdirs.Make(kcfg); err != nil {
		return err
	}
	keeper, err := credskeeper.New(kcfg, log.With("component", "credskeeper"), credskeeper.NewMetrics(prometheus.DefaultRegisterer))
	if err != nil {
		return err
	}

	svc, err := history.New(cfg, log, history.NewMetrics(prometheus.DefaultRegisterer), keeper)
	if err != nil {
		return err
	}
	var reg health.Registry
	svc.RegisterChecks(&reg)
	keeper.RegisterChecks(&reg)

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// HTTP comes up first, so /api/ready answers "not ready" during startup.
	metricsToken := os.Getenv("METRICS_TOKEN")
	srv := &http.Server{
		Addr:              httpAddr,
		Handler:           httpHandler(&reg, metricsToken, svc.InventoryHandler()),
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Error("http server", "error", err)
			os.Exit(1)
		}
	}()

	go keeper.Run(ctx)
	// nats.go reads the creds file before it dials, so a first start waits
	// for the first sync rather than fail the connect.
	if err := keeper.WaitForCreds(ctx); err != nil {
		return err
	}

	nc, err := natsx.Connect(natsx.Options{URLs: []string{natsURL}, Creds: kcfg.CredsFile, Name: "history", Log: log})
	if err != nil {
		return fmt.Errorf("connect %s: %w", natsURL, err)
	}
	if err := svc.Start(nc); err != nil {
		nc.Close()
		return err
	}
	micro, err := svc.AddService(version, thingCode)
	if err != nil {
		svc.Stop()
		nc.Close()
		return fmt.Errorf("micro service: %w", err)
	}
	log.Info("running", "version", version, "thing_code", thingCode, "org", cfg.OrgCode, "http", httpAddr,
		"streams", strings.Join(append([]string{history.TwinStream}, cfg.Streams...), ","))

	<-ctx.Done()
	log.Info("shutting down")

	_ = micro.Stop()
	svc.Stop()
	_ = nc.Drain()
	shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return srv.Shutdown(shutCtx)
}

// configFromEnv reads the service's own settings. lookup tells an unset
// DROP_FIELDS (the default, cred) from one set empty (drop nothing).
func configFromEnv(getenv func(string) string, lookup func(string) (string, bool)) (history.Config, error) {
	cfg := history.Config{
		OrgCode:    getenv("ORG_CODE"),
		MetricsURL: getenv("METRICS_URL"),
		EventsURL:  getenv("EVENTS_URL"),
		Streams:    list(getenv("STREAMS")),
		DropFields: []string{"cred"},
	}
	if v, set := lookup("DROP_FIELDS"); set {
		cfg.DropFields = list(v)
	}
	if !orgCode.MatchString(cfg.OrgCode) {
		return cfg, fmt.Errorf("ORG_CODE is required: the organization's code, the org label on everything stored (got %q)", cfg.OrgCode)
	}
	if cfg.MetricsURL == "" || cfg.EventsURL == "" {
		return cfg, errors.New("METRICS_URL and EVENTS_URL are required: the organization's VictoriaMetrics and VictoriaLogs")
	}
	for _, s := range []struct {
		key string
		dst *int
	}{{"BATCH_SIZE", &cfg.BatchSize}, {"MAX_POINTS", &cfg.MaxPoints}, {"MAX_EVENTS", &cfg.MaxEvents}, {"MAX_CONCURRENT", &cfg.MaxConcurrent}} {
		if v := getenv(s.key); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return cfg, fmt.Errorf("%s must be a whole number above 0, got %q", s.key, v)
			}
			*s.dst = n
		}
	}
	for _, s := range []struct {
		key string
		dst *time.Duration
	}{{"BATCH_WAIT", &cfg.BatchWait}, {"MAX_RANGE", &cfg.MaxRange}, {"QUERY_TIMEOUT", &cfg.QueryTimeout}} {
		if v := getenv(s.key); v != "" {
			d, err := time.ParseDuration(v)
			if err != nil || d <= 0 {
				return cfg, fmt.Errorf("%s must be a positive duration such as 30s, got %q", s.key, v)
			}
			*s.dst = d
		}
	}
	return cfg, nil
}

// list splits a comma-separated value, dropping blanks.
func list(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

// httpHandler serves the process contract and the inventory. /inventory
// asks for METRICS_TOKEN as /metrics does: it is the organization's layout,
// which the platform gives only to a Thing marked reads_inventory.
func httpHandler(reg *health.Registry, metricsToken string, inventory http.Handler) http.Handler {
	started := time.Now()
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/ready", func(w http.ResponseWriter, r *http.Request) {
		health.WriteJSON(w, reg.Run(r.Context(), version, time.Since(started)))
	})
	mux.Handle("GET /metrics", health.MetricsHandler(prometheus.DefaultGatherer, metricsToken))
	mux.Handle("GET /inventory", withToken(inventory, metricsToken))
	return mux
}

func withToken(h http.Handler, token string) http.Handler {
	if token == "" {
		return h
	}
	want := []byte(token)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !health.TokenMatches(r, want) {
			w.Header().Set("WWW-Authenticate", `Basic realm="inventory"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
