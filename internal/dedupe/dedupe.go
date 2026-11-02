// Package dedupe implements the reconnect-only duplicate filter of Phase 2
// §6.2. A WebSocket reconnect can replay recent trades, so for 5 s after a
// reconnect a tick whose fingerprint (symbol, exchange_ts, price, size,
// conditions) was already seen is flagged is_duplicate and kept out of the
// rules. Outside that window two identical prints are legitimate (two
// 100-share fills at the same price and millisecond), so collisions are only
// counted.
package dedupe

import (
	"hash/fnv"
	"math"
	"strings"
	"time"

	"flashcrash/internal/model"
)

type entry struct {
	fp uint64
	at time.Time
}

type Filter struct {
	Window time.Duration // how long after a reconnect duplicates are dropped
	Memory time.Duration // how far back fingerprints are remembered

	armedUntil time.Time
	seen       map[uint64]int // fingerprint -> live occurrences in queue
	queue      []entry        // insertion order, for expiry

	Dropped    int64 // flagged duplicates inside the window
	Collisions int64 // identical prints outside the window (kept)
}

func New(window, memory time.Duration) *Filter {
	return &Filter{Window: window, Memory: memory, seen: make(map[uint64]int, 4096)}
}

// Reconnected arms the filter; called by the ingest client after a new
// socket is subscribed.
func (f *Filter) Reconnected(now time.Time) { f.armedUntil = now.Add(f.Window) }

// Armed reports whether the reconnect window is open at now.
func (f *Filter) Armed(now time.Time) bool { return now.Before(f.armedUntil) }

// Check marks t.IsDuplicate when it is a replay. It returns true when the
// tick should go to the detector.
func (f *Filter) Check(t *model.Tick) bool {
	f.expire(t.IngestTS)
	fp := Fingerprint(t)
	if f.seen[fp] > 0 {
		if f.Armed(t.IngestTS) {
			t.IsDuplicate = true
			f.Dropped++
			return false
		}
		f.Collisions++
	}
	f.seen[fp]++
	f.queue = append(f.queue, entry{fp, t.IngestTS})
	return true
}

func (f *Filter) expire(now time.Time) {
	cut := now.Add(-f.Memory)
	i := 0
	for ; i < len(f.queue) && f.queue[i].at.Before(cut); i++ {
		e := f.queue[i]
		if f.seen[e.fp]--; f.seen[e.fp] <= 0 {
			delete(f.seen, e.fp)
		}
	}
	if i > 0 {
		// Reuse the backing array once the dead prefix dominates.
		f.queue = f.queue[i:]
		if cap(f.queue) > 4*len(f.queue)+1024 {
			f.queue = append([]entry(nil), f.queue...)
		}
	}
}

// Fingerprint hashes the identity fields of a print.
func Fingerprint(t *model.Tick) uint64 {
	h := fnv.New64a()
	var b [8]byte
	put := func(v uint64) {
		for i := range b {
			b[i] = byte(v >> (8 * i))
		}
		h.Write(b[:])
	}
	h.Write([]byte(t.Symbol))
	put(uint64(t.ExchangeTS.UnixNano()))
	put(math.Float64bits(t.Price))
	put(math.Float64bits(t.Size))
	h.Write([]byte(strings.Join(t.Conditions, ",")))
	return h.Sum64()
}
