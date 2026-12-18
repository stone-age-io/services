package history

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/stone-age-io/kit/health"
)

// InventoryPath is the platform route the service reads its organization's
// inventory from, as its own Thing (ADR 0010 rule 5).
const InventoryPath = "/api/me/inventory"

// The route's answer. The field names are the platform's contract
// (TestInventoryFieldNames in the platform repository).
type inventory struct {
	Organization string          `json:"organization"`
	Things       []inventoryItem `json:"things"`
	Locations    []inventoryItem `json:"locations"`
}

type inventoryItem struct {
	Code         string `json:"code"`
	Name         string `json:"name"`
	Type         string `json:"type"`
	Location     string `json:"location"`      // things only
	LocationPath string `json:"location_path"` // things only
	Path         string `json:"path"`          // locations only
}

// snapshot is the last inventory the platform gave, already rendered.
type snapshot struct {
	body      []byte
	things    int
	locations int
	at        time.Time
}

// inventoryLoop reads the inventory now and then every InventoryInterval.
func (s *Service) inventoryLoop(ctx context.Context) {
	t := time.NewTicker(s.cfg.InventoryInterval)
	defer t.Stop()
	for {
		_ = s.refreshInventory(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// refreshInventory reads the inventory once. On any failure it keeps the
// last good answer, so a platform outage leaves the location panels as they
// were, and history_inventory_age_seconds says how old they are.
func (s *Service) refreshInventory(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var inv inventory
	err := s.platform.Get(ctx, InventoryPath, &inv)
	if err == nil && inv.Organization != s.cfg.OrgCode {
		err = fmt.Errorf("the platform answered for organization %q, and ORG_CODE is %q", inv.Organization, s.cfg.OrgCode)
	}
	if err != nil {
		if errors.Is(ctx.Err(), context.Canceled) {
			return err // stopping, not a failure
		}
		s.m.inventoryErrors.Inc()
		msg := err.Error()
		if prev := s.invErr.Swap(&msg); prev == nil || *prev != msg {
			s.log.Warn("cannot read the inventory; serving the last one", "error", msg)
		}
		return err
	}
	var body bytes.Buffer
	things, locations := writeInventory(&body, s.cfg.OrgCode, &inv)
	s.inv.Store(&snapshot{body: body.Bytes(), things: things, locations: locations, at: time.Now()})
	if prev := s.invErr.Swap(nil); prev != nil {
		s.log.Info("inventory read again", "things", things, "locations", locations)
	}
	return nil
}

// InventoryHandler serves the inventory for VictoriaMetrics to scrape, as
// stone_thing_info and stone_location_info (ADR 0004 rule 3). Before the
// first answer it serves 503, so the scrape's up series shows the gap.
func (s *Service) InventoryHandler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		snap := s.inv.Load()
		if snap == nil {
			http.Error(w, "no inventory yet: see the inventory check at /api/ready", http.StatusServiceUnavailable)
			return
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = w.Write(snap.body)
	})
}

// inventoryAge is history_inventory_age_seconds.
func (s *Service) inventoryAge() float64 {
	if snap := s.inv.Load(); snap != nil {
		return time.Since(snap.at).Seconds()
	}
	return time.Since(s.started).Seconds()
}

// checkInventory warns rather than fails: readings and queries work without
// the inventory, and a restart would not fix what stops it.
func (s *Service) checkInventory(context.Context) health.Result {
	snap := s.inv.Load()
	why := ""
	if e := s.invErr.Load(); e != nil {
		why = *e
	}
	const fix = "The history Thing needs reads_inventory, which an owner or admin sets on its edit page, and ORG_CODE must be its organization's code."
	switch {
	case snap == nil && why == "":
		return health.Warn("no inventory yet", fix)
	case snap == nil:
		return health.Warn("no inventory yet: "+why, fix)
	}
	age := time.Since(snap.at).Round(time.Second)
	detail := fmt.Sprintf("%d things, %d locations, read %s ago", snap.things, snap.locations, age)
	if why != "" && age > 3*s.cfg.InventoryInterval {
		return health.Warn(detail+"; the last read failed: "+why, fix)
	}
	return health.OK(detail)
}

// writeInventory writes the Prometheus text format. An empty label is left
// out. A record with no code is left out, as is a second one with the same
// code, so no series is written twice.
func writeInventory(b *bytes.Buffer, org string, inv *inventory) (things, locations int) {
	b.WriteString("# HELP stone_thing_info A Thing in the inventory, with its name, type and location. The value is always 1.\n")
	b.WriteString("# TYPE stone_thing_info gauge\n")
	seen := map[string]bool{}
	for _, t := range inv.Things {
		if t.Code == "" || seen[t.Code] {
			continue
		}
		seen[t.Code] = true
		writeInfo(b, "stone_thing_info", [][2]string{
			{"org", org}, {"thing", t.Code}, {"name", t.Name}, {"thing_type", t.Type},
			{"location", t.Location}, {"location_path", t.LocationPath},
		})
		things++
	}
	b.WriteString("# HELP stone_location_info A Location in the inventory, with its name, type and path. The value is always 1.\n")
	b.WriteString("# TYPE stone_location_info gauge\n")
	seen = map[string]bool{}
	for _, l := range inv.Locations {
		if l.Code == "" || seen[l.Code] {
			continue
		}
		seen[l.Code] = true
		writeInfo(b, "stone_location_info", [][2]string{
			{"org", org}, {"location", l.Code}, {"name", l.Name}, {"location_type", l.Type}, {"location_path", l.Path},
		})
		locations++
	}
	return things, locations
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func writeInfo(b *bytes.Buffer, name string, labels [][2]string) {
	b.WriteString(name)
	b.WriteByte('{')
	first := true
	for _, l := range labels {
		if l[1] == "" {
			continue
		}
		if !first {
			b.WriteByte(',')
		}
		first = false
		b.WriteString(l[0])
		b.WriteString(`="`)
		labelEscaper.WriteString(b, l[1])
		b.WriteByte('"')
	}
	b.WriteString("} 1\n")
}
