package history

import (
	"context"
	"errors"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

// ConsumerName is the durable consumer the service reads every stream with.
// One name for all of them keeps the NATS role short: it grants the consumer
// by name, on any stream (contract/nats_roles/history.yaml). A second
// instance reads through the same consumer and shares the work.
const ConsumerName = "history"

// consumerConfig is the durable consumer on each stream. It starts at the
// first message the stream holds, so a new service writes the history the
// stream already has. While a store is down nothing is acknowledged, and the
// server delivers again after each Redelivery delay, the last one repeating,
// for as long as the stream keeps the message.
func (s *Service) consumerConfig() jetstream.ConsumerConfig {
	return jetstream.ConsumerConfig{
		Durable:       ConsumerName,
		Description:   "history: writes each message to the organization's VictoriaMetrics or VictoriaLogs (ADR 0010)",
		DeliverPolicy: jetstream.DeliverAllPolicy,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       s.cfg.Redelivery[0],
		BackOff:       s.cfg.Redelivery,
		MaxDeliver:    -1,
		MaxAckPending: 10 * s.cfg.BatchSize,
	}
}

// consume reads one stream until ctx ends, binding its consumer again
// whenever it is lost.
func (s *Service) consume(ctx context.Context, stream string) {
	for ctx.Err() == nil {
		cons, err := s.js.CreateOrUpdateConsumer(ctx, stream, s.consumerConfig())
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			why := err.Error()
			if errors.Is(err, jetstream.ErrStreamNotFound) {
				why = "no such stream"
			}
			s.setStream(stream, why)
			sleep(ctx, s.cfg.RetryDelay)
			continue
		}
		s.setStream(stream, "")
		s.log.Info("reading stream", "stream", stream)
		s.read(ctx, stream, cons)
	}
}

// read fetches batches until ctx ends or the consumer is gone.
func (s *Service) read(ctx context.Context, stream string, cons jetstream.Consumer) {
	for ctx.Err() == nil {
		batch, err := cons.Fetch(s.cfg.BatchSize, jetstream.FetchMaxWait(s.cfg.BatchWait))
		if err != nil {
			if lost(err) {
				s.setStream(stream, "consumer lost: "+err.Error())
				return
			}
			sleep(ctx, time.Second) // disconnected: natsx reconnects
			continue
		}
		var msgs []jetstream.Msg
		for m := range batch.Messages() {
			msgs = append(msgs, m)
		}
		if err := batch.Error(); err != nil && lost(err) {
			s.setStream(stream, "consumer lost: "+err.Error())
			return
		}
		if len(msgs) > 0 && !s.process(ctx, msgs) {
			sleep(ctx, s.cfg.RetryDelay)
		}
	}
}

func lost(err error) bool {
	return errors.Is(err, jetstream.ErrConsumerDeleted) || errors.Is(err, jetstream.ErrConsumerNotFound) ||
		errors.Is(err, jetstream.ErrStreamNotFound)
}

// process routes a batch, writes each store's part, and acknowledges what
// was written. A message stored nowhere is acknowledged at once: it has no
// place to go, and delivering it again would change nothing. It reports
// whether every write succeeded.
func (s *Service) process(ctx context.Context, msgs []jetstream.Msg) bool {
	var (
		samples        []sample
		records        []map[string]any
		toMetrics      []jetstream.Msg
		toEvents       []jetstream.Msg
		storedFallback = time.Now()
	)
	for _, m := range msgs {
		at := storedFallback
		if md, err := m.Metadata(); err == nil {
			at = md.Timestamp
		}
		r := s.router.route(m.Subject(), m.Headers(), m.Data(), at)
		switch r.store {
		case storeMetrics:
			samples = append(samples, r.samples...)
			toMetrics = append(toMetrics, m)
		case storeEvents:
			records = append(records, r.record)
			toEvents = append(toEvents, m)
		default:
			s.m.messages.WithLabelValues(r.skip).Inc()
			_ = m.Ack()
		}
	}

	ok := true
	if len(toMetrics) > 0 {
		err := s.metrics.write(ctx, samples)
		s.storeState("metrics", err)
		if err != nil {
			s.m.writeErrors.WithLabelValues("metrics").Inc()
			ok = false
		} else {
			ack(toMetrics)
			s.m.messages.WithLabelValues("written_metrics").Add(float64(len(toMetrics)))
			s.m.samples.Add(float64(len(samples)))
		}
	}
	if len(toEvents) > 0 {
		err := s.events.write(ctx, records)
		s.storeState("events", err)
		if err != nil {
			s.m.writeErrors.WithLabelValues("events").Inc()
			ok = false
		} else {
			ack(toEvents)
			s.m.messages.WithLabelValues("written_events").Add(float64(len(toEvents)))
		}
	}
	return ok
}

func ack(msgs []jetstream.Msg) {
	for _, m := range msgs {
		_ = m.Ack()
	}
}

func sleep(ctx context.Context, d time.Duration) {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
	case <-t.C:
	}
}
