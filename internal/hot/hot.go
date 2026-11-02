// Package hot is the Redis speed layer (Phase 2 §5.1):
//
//	price:{symbol}   HASH  latest price, size, exchange_ts, ingest_ts
//	window:{symbol}  HASH  last closed 1 s window (pct_change, z, counts)
//	alerts           PUB/SUB channel, one JSON message per alert
//	replay:{symbol}  SET   fingerprints seen in the 5 s after a reconnect (TTL 5 s)
//
// Workers never wait on Redis. Prices and windows are coalesced in memory
// and written in one pipeline every FlushEvery, so the Redis load is
// O(symbols) per flush instead of O(ticks) — the "hot cache vs every tick to
// disk" trade-off in RESULTS.md.
package hot

import (
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/redis/go-redis/v9"

	"flashcrash/internal/model"
)

const AlertsChannel = "alerts"

type replayEntry struct {
	symbol string
	fp     uint64
}

type Hot struct {
	rdb        *redis.Client
	log        *slog.Logger
	FlushEvery time.Duration

	mu      sync.Mutex
	prices  map[string]model.Tick
	windows map[string]model.WindowStat
	replay  []replayEntry

	alerts  chan model.Alert
	Dropped atomic.Int64
}

func New(rdb *redis.Client, log *slog.Logger) *Hot {
	return &Hot{rdb: rdb, log: log, FlushEvery: 100 * time.Millisecond,
		prices: make(map[string]model.Tick), windows: make(map[string]model.WindowStat),
		alerts: make(chan model.Alert, 1024)}
}

func Dial(ctx context.Context, addr string) (*redis.Client, error) {
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	var err error
	for i := 0; i < 60; i++ {
		if err = rdb.Ping(ctx).Err(); err == nil {
			return rdb, nil
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil, err
}

func (h *Hot) Price(t *model.Tick) {
	cp := *t
	cp.Raw, cp.Conditions = nil, nil
	h.mu.Lock()
	h.prices[t.Symbol] = cp
	h.mu.Unlock()
}

func (h *Hot) Window(w model.WindowStat) {
	h.mu.Lock()
	h.windows[w.Symbol] = w
	h.mu.Unlock()
}

func (h *Hot) Replay(symbol string, fp uint64) {
	h.mu.Lock()
	if len(h.replay) < 100_000 {
		h.replay = append(h.replay, replayEntry{symbol, fp})
	}
	h.mu.Unlock()
}

// Publish queues an alert for the pub/sub channel without blocking.
func (h *Hot) Publish(a model.Alert) {
	select {
	case h.alerts <- a:
	default:
		h.Dropped.Add(1)
	}
}

func (h *Hot) Run(ctx context.Context) {
	go h.publisher(ctx)
	t := time.NewTicker(h.FlushEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			h.flush(ctx)
		}
	}
}

func (h *Hot) publisher(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case a := <-h.alerts:
			b, _ := json.Marshal(a)
			if err := h.rdb.Publish(ctx, AlertsChannel, b).Err(); err != nil && ctx.Err() == nil {
				h.log.Warn("publish alert", "err", err)
			}
		}
	}
}

func f(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }

func (h *Hot) flush(ctx context.Context) {
	h.mu.Lock()
	prices, windows, replay := h.prices, h.windows, h.replay
	if len(prices) == 0 && len(windows) == 0 && len(replay) == 0 {
		h.mu.Unlock()
		return
	}
	h.prices = make(map[string]model.Tick, len(prices))
	h.windows = make(map[string]model.WindowStat, len(windows))
	h.replay = nil
	h.mu.Unlock()

	p := h.rdb.Pipeline()
	for s, t := range prices {
		p.HSet(ctx, "price:"+s,
			"price", f(t.Price), "size", f(t.Size),
			"exchange_ts", t.ExchangeTS.UTC().Format(time.RFC3339Nano),
			"ingest_ts", t.IngestTS.UTC().Format(time.RFC3339Nano),
			"asset_class", string(t.AssetClass), "venue", t.Venue, "source", t.SourceAdapter)
	}
	for s, w := range windows {
		p.HSet(ctx, "window:"+s,
			"window_end_ts", w.WindowEndTS.UTC().Format(time.RFC3339),
			"last_price", f(w.LastPrice), "pct_change", f(w.PctChange),
			"return_zscore", f(w.ReturnZScore), "trade_count", w.TradeCount, "volume_sum", f(w.VolumeSum))
	}
	for _, r := range replay {
		k := "replay:" + r.symbol
		p.SAdd(ctx, k, strconv.FormatUint(r.fp, 16))
		p.Expire(ctx, k, 5*time.Second)
	}
	if _, err := p.Exec(ctx); err != nil && ctx.Err() == nil {
		h.log.Warn("redis flush", "err", err)
	}
}

// Prices reads every price:* hash (used by the API's /api/v1/prices).
func Prices(ctx context.Context, rdb *redis.Client) (map[string]map[string]string, error) {
	out := map[string]map[string]string{}
	iter := rdb.Scan(ctx, 0, "price:*", 200).Iterator()
	for iter.Next(ctx) {
		k := iter.Val()
		m, err := rdb.HGetAll(ctx, k).Result()
		if err != nil {
			return nil, err
		}
		out[k[len("price:"):]] = m
	}
	return out, iter.Err()
}
