package ingest

import (
	"context"
	"sync"
	"sync/atomic"

	"flashcrash/internal/model"
)

// Ingress is the bounded channel between the socket reader and the worker
// pool (20,000 ticks by default, Phase 2 lock). It never blocks the reader:
// when the channel is full, ticks are coalesced to the latest one per symbol
// and the overwritten ones are counted as drops_backpressure. Memory is
// therefore bounded by capacity + number of symbols, whatever the vendor sends.
type Ingress struct {
	C chan *model.Tick

	mu      sync.Mutex
	pending map[string]*model.Tick
	order   []string
	wake    chan struct{}
	backlog atomic.Bool

	Drops     atomic.Int64
	Coalesced atomic.Int64 // ticks that took the overflow path
}

func NewIngress(capacity int) *Ingress {
	return &Ingress{
		C:       make(chan *model.Tick, capacity),
		pending: make(map[string]*model.Tick),
		wake:    make(chan struct{}, 1),
	}
}

// Offer enqueues t without blocking.
func (in *Ingress) Offer(t *model.Tick) {
	if !in.backlog.Load() {
		select {
		case in.C <- t:
			return
		default:
		}
	}
	// Overflow: keep only the newest tick per symbol until the flusher
	// catches up. While a backlog exists every tick takes this path so a
	// symbol's ticks stay in order.
	in.mu.Lock()
	if _, ok := in.pending[t.Symbol]; ok {
		in.Drops.Add(1)
	} else {
		in.order = append(in.order, t.Symbol)
	}
	in.pending[t.Symbol] = t
	in.backlog.Store(true)
	in.mu.Unlock()
	in.Coalesced.Add(1)
	select {
	case in.wake <- struct{}{}:
	default:
	}
}

// Flush moves coalesced ticks into the channel as space frees up.
func (in *Ingress) Flush(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-in.wake:
		}
		for {
			in.mu.Lock()
			if len(in.order) == 0 {
				in.backlog.Store(false)
				in.mu.Unlock()
				break
			}
			order, pending := in.order, in.pending
			in.order, in.pending = nil, make(map[string]*model.Tick, len(pending))
			in.mu.Unlock()
			for _, s := range order {
				select {
				case in.C <- pending[s]:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}

// Depth is the current channel occupancy, exported as a gauge.
func (in *Ingress) Depth() int { return len(in.C) }
