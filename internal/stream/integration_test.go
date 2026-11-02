//go:build integration

package stream

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"flashcrash/internal/model"
)

func redisClient(t *testing.T) *redis.Client {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis not reachable at %s: %v", addr, err)
	}
	return rdb
}

type rec struct{ alerts, clean atomic.Int64 }

func (r *rec) Raw(model.RawRow)            {}
func (r *rec) Clean(*model.Tick)           { r.clean.Add(1) }
func (r *rec) Window(model.WindowStat)     {}
func (r *rec) Alert(model.Alert)           { r.alerts.Add(1) }
func (r *rec) Latency(model.LatencyMetric) {}

// A batch whose handler fails is not acknowledged and is delivered again:
// the writers group is at-least-once.
func TestPersistAtLeastOnce(t *testing.T) {
	rdb := redisClient(t)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	group := "itest-" + time.Now().Format("150405.000000")
	defer rdb.XGroupDestroy(context.Background(), PersistStream, group)
	// Group starts at "$" for a non-writers name, so create it before producing.
	if err := Ensure(ctx, rdb, PersistStream, group); err != nil {
		t.Fatal(err)
	}

	p := NewProducer(rdb, log)
	go p.Run(ctx)
	sink := PersistSink{P: p}
	sink.Alert(model.Alert{AlertID: "00000000-0000-0000-0000-000000000001", Symbol: "ITEST", RuleID: "pct_drop"})
	sink.Clean(&model.Tick{Symbol: "ITEST", Price: 1, ExchangeTS: time.Now(), IngestTS: time.Now()})

	got := &rec{}
	var calls atomic.Int64
	done := make(chan struct{})
	go Consume(ctx, rdb, PersistStream, group, "c1", 100, func(ms []Message) error {
		if calls.Add(1) == 1 {
			return errors.New("simulated COPY failure")
		}
		for _, m := range ms {
			if err := Decode(m, got); err != nil {
				return err
			}
		}
		if got.alerts.Load() >= 1 && got.clean.Load() >= 1 {
			select {
			case <-done:
			default:
				close(done)
			}
		}
		return nil
	}, log)
	select {
	case <-done:
	case <-time.After(15 * time.Second):
		t.Fatalf("not redelivered: calls=%d alerts=%d clean=%d", calls.Load(), got.alerts.Load(), got.clean.Load())
	}
	if calls.Load() < 2 {
		t.Fatalf("handler called %d times, want a retry", calls.Load())
	}
	time.Sleep(300 * time.Millisecond) // let the XACK of the last batch land
	pend, err := rdb.XPending(context.Background(), PersistStream, group).Result()
	if err == nil && pend.Count != 0 {
		t.Fatalf("pending after ack = %d", pend.Count)
	}
}
