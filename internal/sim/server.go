package sim

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"

	"flashcrash/internal/ingest"
)

type ServerConfig struct {
	Frame       time.Duration // trade batch interval (Finnhub batches too)
	CrashAfter  time.Duration // auto demo crash; 0 disables
	CrashSymbol string
	CrashPct    float64
	CrashOver   time.Duration
	ReplayFor   time.Duration // history replayed after /disconnect
	Log         *slog.Logger
}

// Server speaks the subset of the Finnhub WebSocket protocol the client
// uses: subscribe/unsubscribe, batched "trade" frames and "ping" frames.
type Server struct {
	cfg ServerConfig
	gen *Generator
	up  websocket.Upgrader

	mu      sync.Mutex
	conns   map[*conn]struct{}
	history []frame // last ReplayFor of frames, for reconnect replay
	replay  atomic.Bool

	Sent    atomic.Int64
	Started time.Time
}

type frame struct {
	at     time.Time
	trades []ingest.Trade
}

type conn struct {
	ws   *websocket.Conn
	mu   sync.Mutex
	subs map[string]bool
	out  chan []byte
	drop atomic.Int64
}

func NewServer(gen *Generator, cfg ServerConfig) *Server {
	if cfg.Frame == 0 {
		cfg.Frame = 100 * time.Millisecond
	}
	if cfg.ReplayFor == 0 {
		cfg.ReplayFor = 2 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = slog.Default()
	}
	return &Server{cfg: cfg, gen: gen, conns: map[*conn]struct{}{},
		up: websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}}
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/ws", s.serveWS)
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) { w.Write([]byte("ok\n")) })
	mux.HandleFunc("POST /crash", s.serveCrash)
	mux.HandleFunc("POST /disconnect", s.serveDisconnect)
	mux.HandleFunc("/status", s.serveStatus)
	return mux
}

// Run drives the market clock until ctx ends.
func (s *Server) Run(ctx context.Context) {
	s.Started = time.Now()
	t := time.NewTicker(s.cfg.Frame)
	defer t.Stop()
	ping := time.NewTicker(10 * time.Second)
	defer ping.Stop()
	var auto <-chan time.Time
	if s.cfg.CrashAfter > 0 {
		auto = time.After(s.cfg.CrashAfter)
	}
	last := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-auto:
			s.crash(Crash{Symbol: s.cfg.CrashSymbol, Pct: s.cfg.CrashPct, Over: s.cfg.CrashOver}, now)
		case <-ping.C:
			s.broadcastRaw([]byte(`{"type":"ping"}`))
		case now := <-t.C:
			trades := s.gen.Step(now, now.Sub(last))
			last = now
			s.publish(frame{at: now, trades: trades})
		}
	}
}

func (s *Server) crash(c Crash, now time.Time) bool {
	ok := s.gen.TriggerCrash(c, now)
	if ok {
		s.cfg.Log.Info("demo crash started", "symbol", c.Symbol, "pct", c.Pct, "over", c.Over, "from", s.gen.Price(c.Symbol))
	}
	return ok
}

func (s *Server) publish(f frame) {
	s.mu.Lock()
	s.history = append(s.history, f)
	cut := f.at.Add(-s.cfg.ReplayFor)
	i := 0
	for i < len(s.history) && s.history[i].at.Before(cut) {
		i++
	}
	s.history = s.history[i:]
	conns := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		s.sendTrades(c, f.trades)
	}
}

func (s *Server) sendTrades(c *conn, trades []ingest.Trade) {
	c.mu.Lock()
	sel := make([]ingest.Trade, 0, len(trades))
	for _, t := range trades {
		if c.subs[t.S] {
			sel = append(sel, t)
		}
	}
	c.mu.Unlock()
	if len(sel) == 0 {
		return
	}
	b, _ := json.Marshal(map[string]any{"type": "trade", "data": sel})
	select {
	case c.out <- b:
		s.Sent.Add(int64(len(sel)))
	default:
		c.drop.Add(1) // slow client: drop the frame rather than grow memory
	}
}

func (s *Server) broadcastRaw(b []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for c := range s.conns {
		select {
		case c.out <- b:
		default:
		}
	}
}

func (s *Server) serveWS(w http.ResponseWriter, r *http.Request) {
	ws, err := s.up.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	c := &conn{ws: ws, subs: map[string]bool{}, out: make(chan []byte, 256)}
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
		ws.Close()
	}()

	// c.out is never closed: publishers may still hold c after it leaves
	// the map. The writer stops on quit instead.
	quit := make(chan struct{})
	defer close(quit)
	go func() {
		for {
			select {
			case <-quit:
				return
			case b := <-c.out:
				ws.SetWriteDeadline(time.Now().Add(5 * time.Second))
				if err := ws.WriteMessage(websocket.TextMessage, b); err != nil {
					ws.Close()
					return
				}
			}
		}
	}()

	replayed := false
	for {
		var m struct{ Type, Symbol string }
		ws.SetReadDeadline(time.Time{})
		if err := ws.ReadJSON(&m); err != nil {
			return
		}
		c.mu.Lock()
		switch m.Type {
		case "subscribe":
			c.subs[m.Symbol] = true
		case "unsubscribe":
			delete(c.subs, m.Symbol)
		}
		c.mu.Unlock()
		// After a forced disconnect, replay the last couple of seconds once
		// the client has (re)subscribed, the way some vendors do.
		if !replayed && s.replay.Load() {
			replayed = true
			go func() {
				time.Sleep(200 * time.Millisecond) // let the remaining subscribes land
				s.mu.Lock()
				hist := append([]frame(nil), s.history...)
				s.mu.Unlock()
				for _, f := range hist {
					s.sendTrades(c, f.trades)
				}
				s.replay.Store(false)
				s.cfg.Log.Info("replayed history after reconnect", "frames", len(hist))
			}()
		}
	}
}

func (s *Server) serveCrash(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	c := Crash{Symbol: q.Get("symbol"), Pct: s.cfg.CrashPct, Over: s.cfg.CrashOver}
	if c.Symbol == "" {
		c.Symbol = s.cfg.CrashSymbol
	}
	if v, err := strconv.ParseFloat(q.Get("pct"), 64); err == nil && v > 0 && v < 20 {
		c.Pct = v
	}
	if v, err := time.ParseDuration(q.Get("over")); err == nil && v > 0 {
		c.Over = v
	}
	if !s.crash(c, time.Now()) {
		http.Error(w, "unknown symbol", http.StatusNotFound)
		return
	}
	json.NewEncoder(w).Encode(map[string]any{"crash": c.Symbol, "pct": c.Pct, "over": c.Over.String(),
		"from_price": s.gen.Price(c.Symbol)})
}

// serveDisconnect drops every client socket to exercise reconnect, backoff
// and the 5 s reconnect-only dedupe.
func (s *Server) serveDisconnect(w http.ResponseWriter, _ *http.Request) {
	s.replay.Store(true)
	s.mu.Lock()
	n := len(s.conns)
	for c := range s.conns {
		c.ws.Close()
	}
	s.mu.Unlock()
	s.cfg.Log.Info("dropped client sockets", "count", n)
	json.NewEncoder(w).Encode(map[string]int{"dropped": n})
}

func (s *Server) serveStatus(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	n := len(s.conns)
	s.mu.Unlock()
	s.gen.mu.Lock()
	logs := append([]string(nil), s.gen.Log...)
	s.gen.mu.Unlock()
	json.NewEncoder(w).Encode(map[string]any{"connections": n, "trades_sent": s.Sent.Load(),
		"uptime_s": int(time.Since(s.Started).Seconds()), "crashes": logs,
		"nvda": s.gen.Price("NVDA")})
}
