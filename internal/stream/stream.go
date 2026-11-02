// Package stream is the scale-out transport (Phase 2 §6.4) on Redis Streams:
//
//	ingest  --XADD-->  ticks:shard:{k}   (k = fnv32(symbol) % shards)
//	detector-k  --XREADGROUP "detectors"-->  pipeline core
//	ingest + detectors  --XADD-->  persist  (raw/clean/window/alert/latency rows)
//	writer pods --XREADGROUP "writers"--> COPY, then XACK
//
// Each detector StatefulSet pod owns one shard, so per-symbol state stays
// on one process exactly as in the single-node pipeline. Writers are
// stateless and scale horizontally on the persist consumer group; entries
// are acknowledged only after the COPY succeeds, so a crashed writer's
// rows are re-delivered (at-least-once).
package stream

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"

	"flashcrash/internal/model"
)

const (
	PersistStream  = "persist"
	DetectorsGroup = "detectors"
	WritersGroup   = "writers"
	MaxLen         = 200_000 // approximate cap per stream; oldest entries trimmed
)

func ShardStream(k int) string { return fmt.Sprintf("ticks:shard:%d", k) }

// Message kinds on the streams.
const (
	KindTick      = "tick"
	KindReconnect = "reconnect"
	KindRaw       = "raw"
	KindClean     = "clean"
	KindWindow    = "window"
	KindAlert     = "alert"
	KindLatency   = "latency"
)

type entry struct {
	stream string
	kind   string
	body   []byte
}

// Producer batches XADDs into one pipeline every Every (default 10 ms).
// Add never blocks the caller; when the buffer is full the entry is counted
// in Dropped (backpressure is visible, not silent).
type Producer struct {
	rdb     *redis.Client
	log     *slog.Logger
	Every   time.Duration
	ch      chan entry
	Dropped int64
	mu      sync.Mutex
}

func NewProducer(rdb *redis.Client, log *slog.Logger) *Producer {
	return &Producer{rdb: rdb, log: log, Every: 10 * time.Millisecond, ch: make(chan entry, 100_000)}
}

func (p *Producer) add(stream, kind string, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		return
	}
	select {
	case p.ch <- entry{stream, kind, b}:
	default:
		p.mu.Lock()
		p.Dropped++
		p.mu.Unlock()
	}
}

func (p *Producer) Run(ctx context.Context) {
	t := time.NewTicker(p.Every)
	defer t.Stop()
	batch := make([]entry, 0, 4096)
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-p.ch:
			batch = append(batch, e)
			if len(batch) < cap(batch) {
				continue
			}
		case <-t.C:
		}
		if len(batch) == 0 {
			continue
		}
		pipe := p.rdb.Pipeline()
		for _, e := range batch {
			pipe.XAdd(ctx, &redis.XAddArgs{Stream: e.stream, MaxLen: MaxLen, Approx: true,
				Values: []any{"k", e.kind, "v", e.body}})
		}
		if _, err := pipe.Exec(ctx); err != nil && ctx.Err() == nil {
			p.log.Error("stream XADD failed", "entries", len(batch), "err", err)
		}
		batch = batch[:0]
	}
}

// Tick forwards a normalised tick to its detector shard.
func (p *Producer) Tick(t *model.Tick, shard int) { p.add(ShardStream(shard), KindTick, t) }

// Reconnect tells every detector shard to arm its 5 s dedupe window.
func (p *Producer) Reconnect(at time.Time, shards int) {
	for k := 0; k < shards; k++ {
		p.add(ShardStream(k), KindReconnect, at)
	}
}

// PersistSink makes the producer a model.Sink: rows go to the persist stream.
type PersistSink struct{ P *Producer }

var _ model.Sink = PersistSink{}

func (s PersistSink) Raw(r model.RawRow)            { s.P.add(PersistStream, KindRaw, r) }
func (s PersistSink) Clean(t *model.Tick)           { s.P.add(PersistStream, KindClean, t) }
func (s PersistSink) Window(w model.WindowStat)     { s.P.add(PersistStream, KindWindow, w) }
func (s PersistSink) Alert(a model.Alert)           { s.P.add(PersistStream, KindAlert, a) }
func (s PersistSink) Latency(m model.LatencyMetric) { s.P.add(PersistStream, KindLatency, m) }

// Ensure creates a consumer group (idempotent). Detectors start at "$":
// their state is in memory, so old ticks are useless to them. Writers start
// at "0" so rows produced before the first writer came up are still stored.
func Ensure(ctx context.Context, rdb *redis.Client, stream, group string) error {
	start := "$"
	if group == WritersGroup {
		start = "0"
	}
	err := rdb.XGroupCreateMkStream(ctx, stream, group, start).Err()
	if err != nil && err.Error() != "BUSYGROUP Consumer Group name already exists" {
		return err
	}
	return nil
}

// Message is one decoded stream entry.
type Message struct {
	ID   string
	Kind string
	Body []byte
}

// Consume reads stream entries for group/consumer and hands each batch to
// handle; entries are XACKed only when handle returns nil. Pending entries
// of this consumer (from a crash) are re-read first.
func Consume(ctx context.Context, rdb *redis.Client, stream, group, consumer string, count int64,
	handle func([]Message) error, log *slog.Logger) error {
	if err := Ensure(ctx, rdb, stream, group); err != nil {
		return err
	}
	start := "0" // own pending entries first
	for ctx.Err() == nil {
		res, err := rdb.XReadGroup(ctx, &redis.XReadGroupArgs{Group: group, Consumer: consumer,
			Streams: []string{stream, start}, Count: count, Block: 250 * time.Millisecond}).Result()
		if err == redis.Nil {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			log.Warn("XREADGROUP failed", "stream", stream, "err", err)
			time.Sleep(time.Second)
			continue
		}
		var msgs []Message
		var ids []string
		for _, s := range res {
			for _, m := range s.Messages {
				k, _ := m.Values["k"].(string)
				v, _ := m.Values["v"].(string)
				msgs = append(msgs, Message{ID: m.ID, Kind: k, Body: []byte(v)})
				ids = append(ids, m.ID)
			}
		}
		if len(msgs) == 0 {
			start = ">" // pending drained; switch to new entries
			continue
		}
		if err := handle(msgs); err != nil {
			log.Warn("batch not acknowledged; will retry", "stream", stream, "entries", len(msgs), "err", err)
			start = "0"
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if err := rdb.XAck(ctx, stream, group, ids...).Err(); err != nil && ctx.Err() == nil {
			log.Warn("XACK failed", "err", err)
		}
	}
	return nil
}

// Decode applies a persist-stream message to a sink (the COPY writer).
func Decode(m Message, sink model.Sink) error {
	switch m.Kind {
	case KindRaw:
		var r model.RawRow
		if err := json.Unmarshal(m.Body, &r); err != nil {
			return err
		}
		sink.Raw(r)
	case KindClean:
		var t model.Tick
		if err := json.Unmarshal(m.Body, &t); err != nil {
			return err
		}
		sink.Clean(&t)
	case KindWindow:
		var w model.WindowStat
		if err := json.Unmarshal(m.Body, &w); err != nil {
			return err
		}
		sink.Window(w)
	case KindAlert:
		var a model.Alert
		if err := json.Unmarshal(m.Body, &a); err != nil {
			return err
		}
		sink.Alert(a)
	case KindLatency:
		var l model.LatencyMetric
		if err := json.Unmarshal(m.Body, &l); err != nil {
			return err
		}
		sink.Latency(l)
	default:
		return fmt.Errorf("unknown kind %q", m.Kind)
	}
	return nil
}
