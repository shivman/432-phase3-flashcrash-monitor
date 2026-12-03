// Command flashcrash is the single binary behind every service of the
// High-Frequency Market Flash Crash Monitor (MSDS 432, Group 3, Project 3).
//
//	flashcrash ingest      WebSocket ingest; in MODE=single also detects and writes
//	flashcrash detector    scale-out detector shard (Redis Streams consumer)
//	flashcrash writer      scale-out COPY writer (Redis Streams consumer group)
//	flashcrash alert-api   REST + SSE over the serving zone
//	flashcrash agent       post-alert Black Swan / context side layer (not hot path)
//	flashcrash simulator   Finnhub-protocol market simulator with crash scripting
//	flashcrash migrate     apply migrations and seed instrument_ref
//	flashcrash enrich      geocode venues with Nominatim
//	flashcrash archive     export a day of ticks_clean to Parquet
//	flashcrash retention   show compression/retention jobs and chunk sizes
//	flashcrash bench       run the load tests behind RESULTS.md
//	flashcrash healthcheck GET a URL; exit 0 on 2xx (distroless has no curl)
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"
	_ "time/tzdata" // session calendars work in distroless images

	"github.com/jackc/pgx/v5/pgxpool"

	"flashcrash/internal/agent"
	"flashcrash/internal/api"
	"flashcrash/internal/archive"
	"flashcrash/internal/bench"
	"flashcrash/internal/config"
	"flashcrash/internal/detect"
	"flashcrash/internal/enrich"
	"flashcrash/internal/hot"
	"flashcrash/internal/ingest"
	"flashcrash/internal/metrics"
	"flashcrash/internal/model"
	"flashcrash/internal/pipeline"
	"flashcrash/internal/sim"
	"flashcrash/internal/store"
	"flashcrash/internal/stream"
	"flashcrash/internal/symbols"
)

func usage() {
	fmt.Fprintln(os.Stderr, `usage: flashcrash <command> [flags]

commands: ingest detector writer alert-api agent simulator migrate enrich archive retention bench healthcheck
configuration is read from the environment; see .env.example`)
	os.Exit(2)
}

func main() {
	if len(os.Args) < 2 {
		usage()
	}
	cfg := config.Load()
	if err := cfg.Validate(); err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(2)
	}
	log := newLogger(cfg.LogLevel)
	slog.SetDefault(log)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	cmds := map[string]func(context.Context, config.Config, *slog.Logger, []string) error{
		"ingest": runIngest, "detector": runDetector, "writer": runWriter, "alert-api": runAPI,
		"agent": runAgent, "simulator": runSimulator, "migrate": runMigrate, "enrich": runEnrich,
		"archive": runArchive, "retention": runRetention, "bench": runBench, "healthcheck": runHealthcheck,
	}
	fn, ok := cmds[os.Args[1]]
	if !ok {
		usage()
	}
	if err := fn(ctx, cfg, log, os.Args[2:]); err != nil && !errors.Is(err, context.Canceled) {
		log.Error(os.Args[1]+" failed", "err", err)
		os.Exit(1)
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		log.Info("shutdown signal handled", "command", os.Args[1])
	}
}

func newLogger(level string) *slog.Logger {
	var l slog.Level
	l.UnmarshalText([]byte(level))
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: l}))
}

func serveHTTP(ctx context.Context, addr string, h http.Handler, log *slog.Logger) {
	srv := &http.Server{Addr: addr, Handler: h, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		srv.Shutdown(sctx)
	}()
	go func() {
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Error("http server", "addr", addr, "err", err)
		}
	}()
}

func registry(cfg config.Config) *symbols.Registry {
	list := symbols.ForMarkets(cfg.Markets).All()
	if cfg.Synthetic > 0 {
		list = append(append([]symbols.Instrument(nil), list...), symbols.Synthetic(cfg.Synthetic, cfg.SynthTPS)...)
	}
	return symbols.New(list)
}

func detectConfig(cfg config.Config) detect.Config {
	d := detect.Defaults()
	d.SessionGate = cfg.Gate()
	return d
}

// ---------------------------------------------------------------- ingest

func runIngest(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	reg := registry(cfg)
	rdb, err := hot.Dial(ctx, cfg.RedisAddr)
	if err != nil {
		return err
	}
	h := hot.New(rdb, log)
	go h.Run(ctx)

	opts := pipeline.Options{Detect: detectConfig(cfg), Hot: h, Log: log,
		Normalizer: ingest.NewNormalizer(reg, cfg.Adapter())}
	var producer *stream.Producer
	switch cfg.Mode {
	case "scaleout":
		producer = stream.NewProducer(rdb, log)
		go producer.Run(ctx)
		opts.Sink = stream.PersistSink{P: producer}
		opts.Forward = func(t *model.Tick) { producer.Tick(t, pipeline.Shard(t.Symbol, cfg.Shards)) }
	default:
		pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
		if err != nil {
			return err
		}
		defer pool.Close()
		w := store.NewWriter(pool, log)
		go w.Run(ctx)
		opts.Sink = w
		b := &store.RefreshingBaseline{}
		go b.Run(ctx, pool, cfg.BaselineDays, 10*time.Minute, log)
		opts.Baseline = b
	}
	p := pipeline.New(opts)

	batches := make(chan ingest.Batch, 256)
	client := ingest.NewClient(ingest.ClientConfig{URL: cfg.IngestURL(), Token: cfg.FinnhubKey,
		Symbols: reg.VendorSymbols(), Logger: log,
		OnReconnect: func(at time.Time) {
			p.OnReconnect(at)
			if producer != nil {
				producer.Reconnect(at, cfg.Shards)
			}
		}})
	serveHTTP(ctx, cfg.HTTPAddr, metrics.Handler(client.Connected.Load), log)
	log.Info("ingest starting", "mode", cfg.Mode, "feed", redact(cfg.IngestURL()), "adapter", cfg.Adapter(),
		"symbols", len(reg.All()), "session_gate", cfg.Gate(), "shards", cfg.Shards)
	go client.Run(ctx, batches)
	p.Run(ctx, batches)
	// Writer.Run already flushes on cancel; brief pause so the final COPY lands.
	time.Sleep(500 * time.Millisecond)
	log.Info("ingest shutdown complete", "accepted", p.Accepted.Load(), "drops", p.Ingress.Drops.Load())
	return nil
}

func redact(u string) string {
	if i := strings.Index(u, "token="); i >= 0 {
		return u[:i] + "token=***"
	}
	return u
}

// -------------------------------------------------------------- detector

func runDetector(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	shard := cfg.ShardIndex()
	rdb, err := hot.Dial(ctx, cfg.RedisAddr)
	if err != nil {
		return err
	}
	h := hot.New(rdb, log)
	go h.Run(ctx)
	producer := stream.NewProducer(rdb, log)
	go producer.Run(ctx)
	opts := pipeline.Options{Detect: detectConfig(cfg), Hot: h, Log: log, Sink: stream.PersistSink{P: producer}}
	if pool, err := pgxpool.New(ctx, cfg.DatabaseURL); err == nil {
		b := &store.RefreshingBaseline{}
		go b.Run(ctx, pool, cfg.BaselineDays, 10*time.Minute, log)
		opts.Baseline = b
		defer pool.Close()
	}
	p := pipeline.New(opts)
	go p.RunCore(ctx)
	serveHTTP(ctx, cfg.HTTPAddr, metrics.Handler(nil), log)
	name, _ := os.Hostname()
	src := stream.ShardStream(shard)
	log.Info("detector shard starting", "shard", shard, "stream", src)
	return stream.Consume(ctx, rdb, src, stream.DetectorsGroup, name, 2000, func(ms []stream.Message) error {
		for _, m := range ms {
			switch m.Kind {
			case stream.KindTick:
				var t model.Tick
				if json.Unmarshal(m.Body, &t) == nil {
					p.Ingress.Offer(&t)
				}
			case stream.KindReconnect:
				var at time.Time
				if json.Unmarshal(m.Body, &at) == nil {
					p.OnReconnect(at)
				}
			}
		}
		return nil // detection state is in memory: ack on receipt (at-most-once)
	}, log)
}

// ---------------------------------------------------------------- writer

func runWriter(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
	if err != nil {
		return err
	}
	defer pool.Close()
	rdb, err := hot.Dial(ctx, cfg.RedisAddr)
	if err != nil {
		return err
	}
	w := store.NewWriter(pool, log)
	serveHTTP(ctx, cfg.HTTPAddr, metrics.Handler(nil), log)
	name, _ := os.Hostname()
	log.Info("writer starting", "consumer", name, "group", stream.WritersGroup)
	return stream.Consume(ctx, rdb, stream.PersistStream, stream.WritersGroup, name, 5000, func(ms []stream.Message) error {
		for _, m := range ms {
			if err := stream.Decode(m, w); err != nil {
				log.Warn("skipping undecodable entry", "id", m.ID, "err", err)
			}
		}
		return w.Flush(ctx) // ack only after COPY succeeded
	}, log)
}

// ------------------------------------------------------------- alert-api

func runAPI(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
	if err != nil {
		return err
	}
	defer pool.Close()
	rdb, err := hot.Dial(ctx, cfg.RedisAddr)
	if err != nil {
		return err
	}
	s := &api.Server{DB: &store.Queries{Pool: pool}, Hot: api.RedisHot{RDB: rdb}, Log: log}
	log.Info("alert-api listening", "addr", cfg.HTTPAddr)
	serveHTTP(ctx, cfg.HTTPAddr, s.Handler(), log)
	<-ctx.Done()
	return nil
}

// ----------------------------------------------------------------- agent

func runAgent(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
	if err != nil {
		return err
	}
	defer pool.Close()
	rdb, err := hot.Dial(ctx, cfg.RedisAddr)
	if err != nil {
		return err
	}
	log.Info("agent side layer starting (post-alert; not on hot path)")
	return agent.Run(ctx, rdb, pool, log)
}

// ------------------------------------------------------------- simulator

func runSimulator(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	reg := registry(cfg)
	g := sim.NewGenerator(reg.All(), cfg.SimSeed)
	s := sim.NewServer(g, sim.ServerConfig{CrashAfter: cfg.CrashAfter, CrashSymbol: cfg.CrashSymbol,
		CrashPct: cfg.CrashPct, CrashOver: cfg.CrashOver, Log: log})
	log.Info("simulator listening", "addr", cfg.SimAddr, "symbols", len(reg.All()),
		"auto_crash", cfg.CrashSymbol, "after", cfg.CrashAfter, "pct", cfg.CrashPct, "over", cfg.CrashOver)
	serveHTTP(ctx, cfg.SimAddr, s.Handler(), log)
	s.Run(ctx)
	return nil
}

// ----------------------------------------------------------- batch jobs

func runMigrate(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := store.Migrate(ctx, pool, log); err != nil {
		return err
	}
	list := symbols.ForMarkets(cfg.Markets).All() // synthetic symbols are never seeded
	if err := store.SeedInstruments(ctx, pool, list); err != nil {
		return err
	}
	log.Info("instrument_ref seeded", "instruments", len(list))
	return nil
}

func runEnrich(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
	if err != nil {
		return err
	}
	defer pool.Close()
	g := enrich.NewGeocoder(cfg.NominatimURL, cfg.UserAgent, cfg.GeocodeCache)
	return enrich.Run(ctx, pool, g, log)
}

func runArchive(ctx context.Context, cfg config.Config, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("archive", flag.ExitOnError)
	date := fs.String("date", "", "UTC day to export (YYYY-MM-DD); default yesterday")
	today := fs.Bool("today", false, "export today so far (demo)")
	fs.Parse(args)
	day := time.Now().UTC().Add(-24 * time.Hour)
	if *today {
		day = time.Now().UTC()
	}
	if *date != "" {
		d, err := time.Parse("2006-01-02", *date)
		if err != nil {
			return err
		}
		day = d
	}
	pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
	if err != nil {
		return err
	}
	defer pool.Close()
	_, _, err = archive.ExportDay(ctx, pool, cfg.ArchiveDir, day, log)
	return err
}

func runRetention(ctx context.Context, cfg config.Config, log *slog.Logger, _ []string) error {
	pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
	if err != nil {
		return err
	}
	defer pool.Close()
	rows, err := pool.Query(ctx, `
		SELECT j.hypertable_schema || '.' || j.hypertable_name, j.proc_name, j.schedule_interval::text,
		       coalesce(j.config->>'drop_after', j.config->>'compress_after', ''),
		       coalesce(s.last_run_status, 'never'), coalesce(s.next_start::text, '')
		FROM timescaledb_information.jobs j
		LEFT JOIN timescaledb_information.job_stats s USING (job_id)
		WHERE j.hypertable_name IS NOT NULL ORDER BY 1, 2`)
	if err != nil {
		return err
	}
	fmt.Printf("%-34s %-28s %-10s %-10s %-8s %s\n", "hypertable", "job", "every", "after", "last", "next")
	for rows.Next() {
		var ht, proc, every, after, last, next string
		if err := rows.Scan(&ht, &proc, &every, &after, &last, &next); err != nil {
			return err
		}
		fmt.Printf("%-34s %-28s %-10s %-10s %-8s %s\n", ht, proc, every, after, last, next)
	}
	rows.Close()
	rows, err = pool.Query(ctx, `
		SELECT hypertable_schema || '.' || hypertable_name,
		       (SELECT count(*) FROM timescaledb_information.chunks c
		         WHERE c.hypertable_schema = h.hypertable_schema AND c.hypertable_name = h.hypertable_name),
		       pg_size_pretty(hypertable_size(format('%I.%I', hypertable_schema, hypertable_name)::regclass))
		FROM timescaledb_information.hypertables h ORDER BY 1`)
	if err != nil {
		return err
	}
	fmt.Printf("\n%-34s %-7s %s\n", "hypertable", "chunks", "size")
	for rows.Next() {
		var ht, size string
		var n int
		if err := rows.Scan(&ht, &n, &size); err != nil {
			return err
		}
		fmt.Printf("%-34s %-7d %s\n", ht, n, size)
	}
	return rows.Err()
}

// ------------------------------------------------------------------ bench

func runBench(ctx context.Context, cfg config.Config, log *slog.Logger, args []string) error {
	fs := flag.NewFlagSet("bench", flag.ExitOnError)
	which := fs.String("run", "rules,scale,herd,store", "scenarios")
	nSym := fs.Int("symbols", 2000, "symbols for scale/herd")
	tps := fs.Float64("tps", 5, "ticks per symbol per second (scale)")
	secs := fs.Duration("duration", 20*time.Second, "scale duration")
	burst := fs.Int("burst", 50000, "herd burst size")
	out := fs.String("out", "", "also write results as JSON to this file")
	fs.Parse(args)
	var res []bench.Result
	emit := func(r bench.Result) {
		b, _ := json.Marshal(r)
		fmt.Println(string(b))
		res = append(res, r)
	}
	for _, s := range strings.Split(*which, ",") {
		switch strings.TrimSpace(s) {
		case "rules":
			emit(bench.Rules(2_000_000))
		case "scale":
			emit(bench.Scale(ctx, *nSym, *tps, *secs))
		case "herd":
			emit(bench.Herd(ctx, *nSym, *burst))
		case "store":
			pool, err := store.Connect(ctx, cfg.DatabaseURL, log)
			if err != nil {
				log.Warn("store bench skipped: no database", "err", err)
				continue
			}
			r, err := bench.Store(ctx, pool, 100_000)
			pool.Close()
			if err != nil {
				return err
			}
			emit(r)
		}
	}
	if *out != "" {
		b, _ := json.MarshalIndent(res, "", "  ")
		return os.WriteFile(*out, b, 0o644)
	}
	return nil
}

func runHealthcheck(_ context.Context, _ config.Config, _ *slog.Logger, args []string) error {
	url := "http://localhost:9100/healthz"
	if len(args) > 0 {
		url = args[0]
	}
	c := http.Client{Timeout: 3 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode/100 != 2 {
		return fmt.Errorf("%s: HTTP %d", url, resp.StatusCode)
	}
	return nil
}
