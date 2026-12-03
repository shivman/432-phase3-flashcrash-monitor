// Package pipeline wires the hot path:
//
//	socket reader -> normalizer -> bounded ingress (20,000) -> dispatcher
//	  -> 8 workers by hash(symbol) % 8 -> detector -> sink (COPY writer) + Redis
//
// Each symbol is owned by exactly one worker, so per-symbol state (ring
// buffer, dedupe fingerprints, price band) needs no locks and ticks for a
// symbol are processed in arrival (ingest_seq) order.
package pipeline

import (
	"context"
	"hash/fnv"
	"log/slog"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"flashcrash/internal/dedupe"
	"flashcrash/internal/detect"
	"flashcrash/internal/hot"
	"flashcrash/internal/ingest"
	"flashcrash/internal/metrics"
	"flashcrash/internal/model"
)

type Options struct {
	Workers    int
	ChannelCap int
	WorkerCap  int
	Detect     detect.Config
	Baseline   detect.Baseline
	Sink       model.Sink
	Hot        *hot.Hot // optional
	Normalizer *ingest.Normalizer
	Log        *slog.Logger
	// Forward, when set, sends normalised ticks somewhere else (the shard
	// streams in scale-out mode) instead of the local worker pool.
	Forward func(*model.Tick)
	OnAlert func(model.Alert) // test hook
}

type Pipeline struct {
	o       Options
	Ingress *ingest.Ingress
	workers []*worker

	reconnectAt atomic.Int64 // unix nanos of the latest reconnect
	reconnects  atomic.Int64
	rejects     atomic.Int64
	Accepted    atomic.Int64

	lastDrops, lastRejects, lastReconnects int64
}

func New(o Options) *Pipeline {
	if o.Workers <= 0 {
		o.Workers = 8
	}
	if o.ChannelCap <= 0 {
		o.ChannelCap = 20_000 // Phase 2 locked design (crypto burst EDA)
	}
	if o.WorkerCap <= 0 {
		o.WorkerCap = 1024
	}
	if o.Log == nil {
		o.Log = slog.Default()
	}
	if o.Baseline == nil {
		o.Baseline = detect.NoBaseline{}
	}
	p := &Pipeline{o: o, Ingress: ingest.NewIngress(o.ChannelCap)}
	for i := 0; i < o.Workers; i++ {
		w := &worker{p: p, id: i, in: make(chan *model.Tick, o.WorkerCap),
			filter: dedupe.New(5*time.Second, 15*time.Second), band: ingest.NewBand(0.20),
			lat: make(map[model.AssetClass][]float64)}
		w.det = detect.New(o.Detect, o.Baseline, &emitter{p: p})
		p.workers = append(p.workers, w)
	}
	return p
}

// OnReconnect is wired to the ingest client: it arms the 5 s dedupe window
// in every worker.
func (p *Pipeline) OnReconnect(at time.Time) {
	p.reconnectAt.Store(at.UnixNano())
	p.reconnects.Add(1)
	metrics.Reconnects.Inc()
}

// Shard is the routing function, shared with the scale-out ingest.
func Shard(symbol string, n int) int {
	h := fnv.New32a()
	h.Write([]byte(symbol))
	return int(h.Sum32() % uint32(n))
}

// Run starts the normaliser loop over batches plus the core. It returns
// when ctx is cancelled.
func (p *Pipeline) Run(ctx context.Context, batches <-chan ingest.Batch) {
	go p.normalize(ctx, batches)
	p.RunCore(ctx)
}

// RunCore runs ingress flushing, dispatch, workers and the 1 s roll-up.
// Detector shards in scale-out mode call it directly and feed Ingress.
// On cancel it drains buffered ticks, waits for workers, then logs shutdown.
func (p *Pipeline) RunCore(ctx context.Context) {
	var wg sync.WaitGroup
	go p.Ingress.Flush(ctx)
	for _, w := range p.workers {
		wg.Add(1)
		go func(w *worker) { defer wg.Done(); w.run(ctx) }(w)
	}
	go p.rollup(ctx)
	p.dispatch(ctx)
	drained := p.drainWorkers()
	wg.Wait()
	if p.o.Log != nil {
		p.o.Log.Info("pipeline graceful shutdown complete",
			"drained", drained, "accepted", p.Accepted.Load(), "drops", p.Ingress.Drops.Load())
	}
}

// drainWorkers pulls any ticks still sitting in ingress or worker channels
// after cancel so buffered work is not abandoned on SIGTERM.
func (p *Pipeline) drainWorkers() int {
	n := 0
	for {
		select {
		case t := <-p.Ingress.C:
			w := p.workers[Shard(t.Symbol, len(p.workers))]
			w.process(t)
			n++
		default:
			for _, w := range p.workers {
				n += w.drain()
			}
			return n
		}
	}
}

func (w *worker) drain() int {
	n := 0
	for {
		select {
		case t := <-w.in:
			w.process(t)
			n++
		default:
			return n
		}
	}
}

func (p *Pipeline) normalize(ctx context.Context, batches <-chan ingest.Batch) {
	n := p.o.Normalizer
	for {
		var b ingest.Batch
		select {
		case <-ctx.Done():
			return
		case b = <-batches:
		}
		for i, tr := range b.Trades {
			t, reason := n.Normalize(tr, b.Received)
			p.o.Sink.Raw(model.RawRow{SourceAdapter: t.SourceAdapter, AssetClass: string(t.AssetClass),
				Symbol: t.Symbol, Venue: t.Venue, Payload: b.Raw[i], IngestTS: t.IngestTS})
			if reason != "" {
				p.rejects.Add(1)
				metrics.Rejects.WithLabelValues(reason).Inc()
				continue
			}
			tk := t
			if p.o.Forward != nil {
				p.o.Forward(&tk)
				continue
			}
			p.Ingress.Offer(&tk)
		}
	}
}

func (p *Pipeline) dispatch(ctx context.Context) {
	n := len(p.workers)
	for {
		select {
		case <-ctx.Done():
			return
		case t := <-p.Ingress.C:
			w := p.workers[Shard(t.Symbol, n)]
			select {
			case w.in <- t:
			case <-ctx.Done():
				return
			}
		}
	}
}

// emitter fans detector output to the sink, Redis and metrics.
type emitter struct{ p *Pipeline }

func (e *emitter) Alert(a model.Alert) {
	metrics.Alerts.WithLabelValues(a.RuleID, string(a.Severity)).Inc()
	e.p.o.Sink.Alert(a)
	if e.p.o.Hot != nil {
		e.p.o.Hot.Publish(a)
	}
	if e.p.o.OnAlert != nil {
		e.p.o.OnAlert(a)
	}
	e.p.o.Log.Info("ALERT", "symbol", a.Symbol, "rule", a.RuleID, "severity", a.Severity,
		"metric", a.MetricValue, "price", a.TriggerPrice, "ingest_to_alert_ms", a.LatencyMsIngestToAlert)
}

func (e *emitter) Window(w model.WindowStat) {
	e.p.o.Sink.Window(w)
	if e.p.o.Hot != nil {
		e.p.o.Hot.Window(w)
	}
}

type worker struct {
	p      *Pipeline
	id     int
	in     chan *model.Tick
	det    *detect.Detector
	filter *dedupe.Filter
	band   *ingest.Band
	seenRe int64

	mu  sync.Mutex
	lat map[model.AssetClass][]float64 // ingest->decision ms, since last roll-up
}

func (w *worker) run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			// Leave remaining ticks for drainWorkers after dispatch stops.
			return
		case t := <-w.in:
			w.process(t)
		}
	}
}

func (w *worker) process(t *model.Tick) {
	p := w.p
	if re := p.reconnectAt.Load(); re != w.seenRe {
		w.seenRe = re
		w.filter.Reconnected(time.Unix(0, re))
	}
	if !w.band.OK(t) {
		p.rejects.Add(1)
		metrics.Rejects.WithLabelValues(ingest.RejectBand).Inc()
		return
	}
	armed := w.filter.Armed(t.IngestTS)
	collisions := w.filter.Collisions
	pass := w.filter.Check(t)
	if w.filter.Collisions != collisions {
		metrics.Collisions.Inc()
	}
	if armed && p.o.Hot != nil {
		p.o.Hot.Replay(t.Symbol, dedupe.Fingerprint(t))
	}
	p.o.Sink.Clean(t) // duplicates are kept for audit
	if !pass {
		metrics.Duplicates.Inc()
		return
	}
	w.det.Process(t)
	lat := time.Since(t.IngestTS)
	metrics.Decision.Observe(lat.Seconds())
	metrics.Ticks.WithLabelValues(string(t.AssetClass)).Inc()
	p.Accepted.Add(1)
	if p.o.Hot != nil {
		p.o.Hot.Price(t)
	}
	w.mu.Lock()
	w.lat[t.AssetClass] = append(w.lat[t.AssetClass], float64(lat.Microseconds())/1000)
	w.mu.Unlock()
}

// rollup writes one serving.latency_metrics row per second for ALL and one
// per asset class (symbol = 'ALL').
func (p *Pipeline) rollup(ctx context.Context) {
	t := time.NewTicker(time.Second)
	defer t.Stop()
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			p.rollOnce(now, now.Sub(last))
			last = now
		}
	}
}

func (p *Pipeline) rollOnce(now time.Time, span time.Duration) {
	metrics.IngressDepth.Set(float64(p.Ingress.Depth()))
	byClass := map[model.AssetClass][]float64{}
	for _, w := range p.workers {
		w.mu.Lock()
		for c, s := range w.lat {
			byClass[c] = append(byClass[c], s...)
			w.lat[c] = s[:0]
		}
		w.mu.Unlock()
	}
	drops := p.Ingress.Drops.Load()
	rejects := p.rejects.Load()
	recon := p.reconnects.Load()
	dDrops, dRej, dRec := drops-p.lastDrops, rejects-p.lastRejects, recon-p.lastReconnects
	p.lastDrops, p.lastRejects, p.lastReconnects = drops, rejects, recon
	metrics.DropsBackpressure.Add(float64(dDrops))

	ts := now.Truncate(time.Second)
	secs := span.Seconds()
	if secs <= 0 {
		secs = 1
	}
	var all []float64
	classes := make([]string, 0, len(byClass))
	for c := range byClass {
		classes = append(classes, string(c))
	}
	sort.Strings(classes)
	for _, c := range classes {
		s := byClass[model.AssetClass(c)]
		if len(s) == 0 {
			continue
		}
		all = append(all, s...)
		p50, p95 := Percentiles(s)
		p.o.Sink.Latency(model.LatencyMetric{MetricTS: ts, Symbol: "ALL", AssetClass: c,
			P50LatencyMs: p50, P95LatencyMs: p95, TicksPerSec: float64(len(s)) / secs})
	}
	p50, p95 := Percentiles(all)
	p.o.Sink.Latency(model.LatencyMetric{MetricTS: ts, Symbol: "ALL", AssetClass: "ALL",
		P50LatencyMs: p50, P95LatencyMs: p95, TicksPerSec: float64(len(all)) / secs,
		Rejects: int(dRej), DropsBackpressure: int(dDrops), Reconnects: int(dRec)})
}

// Percentiles returns p50 and p95 (nearest rank). The input is sorted in place.
func Percentiles(s []float64) (float64, float64) {
	if len(s) == 0 {
		return 0, 0
	}
	sort.Float64s(s)
	at := func(q float64) float64 {
		i := int(q*float64(len(s))+0.999999) - 1
		if i < 0 {
			i = 0
		}
		if i >= len(s) {
			i = len(s) - 1
		}
		return s[i]
	}
	return at(0.50), at(0.95)
}
