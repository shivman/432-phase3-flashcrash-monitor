package ingest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"

	"flashcrash/internal/model"
	"flashcrash/internal/symbols"
)

func TestParse(t *testing.T) {
	now := time.Now()
	b, err := Parse([]byte(`{"type":"trade","data":[{"s":"NVDA","p":190.5,"t":1762099200000,"v":100,"c":["1","12"]},{"s":"BINANCE:BTCUSDT","p":70000,"t":1762099200001,"v":0.01}]}`), now)
	if err != nil || len(b.Trades) != 2 || b.Trades[0].C[1] != "12" || string(b.Raw[1]) == "" {
		t.Fatalf("parse: %+v %v", b, err)
	}
	if b, _ := Parse([]byte(`{"type":"ping"}`), now); len(b.Trades) != 0 {
		t.Fatal("ping must give no trades")
	}
	if _, err := Parse([]byte(`{"type":"error","msg":"Invalid token"}`), now); err == nil || !strings.Contains(err.Error(), "Invalid token") {
		t.Fatalf("error frame: %v", err)
	}
}

func TestNormalize(t *testing.T) {
	n := NewNormalizer(symbols.ForMarkets("equity,fx,crypto"), "simulator")
	recv := time.UnixMilli(1762099200500)

	tk, rej := n.Normalize(Trade{S: "OANDA:EUR_USD", P: 1.08, T: 1762099200400}, recv)
	if rej != "" || tk.Symbol != "EURUSD" || tk.AssetClass != model.FX || tk.Venue != "OTC-FX" || tk.TSQuality != model.TSOK {
		t.Fatalf("fx: %+v %q", tk, rej)
	}
	if _, rej := n.Normalize(Trade{S: "GME", P: 20, T: 1762099200400}, recv); rej != RejectNotAllowed {
		t.Fatalf("allow-list: %q", rej)
	}
	if _, rej := n.Normalize(Trade{S: "NVDA", P: 0, T: 1762099200400}, recv); rej != RejectBadPrice {
		t.Fatalf("price: %q", rej)
	}
	// 5 s in the future: untrusted clock -> ingest_ts, degraded.
	tk, _ = n.Normalize(Trade{S: "NVDA", P: 190, T: 1762099205500}, recv)
	if tk.TSQuality != model.TSDegraded || !tk.ExchangeTS.Equal(recv) {
		t.Fatalf("skew: %+v", tk)
	}
	if tk.IngestSeq != 4 {
		t.Fatalf("ingest_seq should count every trade, got %d", tk.IngestSeq)
	}
}

func TestBand(t *testing.T) {
	b := NewBand(0.20)
	ok := func(p float64) bool { return b.OK(&model.Tick{Symbol: "X", Price: p}) }
	if !ok(100) || !ok(85) || ok(50) || !ok(84) {
		t.Fatal("band check wrong")
	}
}

func TestBackoff(t *testing.T) {
	for n := 0; n < 40; n++ {
		d := Backoff(n, 500*time.Millisecond, 30*time.Second)
		if d <= 0 || d > 30*time.Second {
			t.Fatalf("attempt %d: %v", n, d)
		}
	}
}

func TestIngressCoalesces(t *testing.T) {
	in := NewIngress(2)
	for i := 0; i < 10; i++ {
		in.Offer(&model.Tick{Symbol: "NVDA", Price: float64(i)})
	}
	in.Offer(&model.Tick{Symbol: "AAPL", Price: 1})
	// 2 in the channel, NVDA 2..9 coalesced to 9 (7 drops), AAPL pending.
	if got := in.Drops.Load(); got != 7 {
		t.Fatalf("drops = %d, want 7", got)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go in.Flush(ctx)
	var got []float64
	for i := 0; i < 4; i++ {
		got = append(got, (<-in.C).Price)
	}
	if got[0] != 0 || got[1] != 1 || got[2] != 9 || got[3] != 1 {
		t.Fatalf("order after coalescing: %v", got)
	}
}

// TestClientReconnect runs the real client against a Finnhub-protocol
// server that drops the first connection.
func TestClientReconnect(t *testing.T) {
	var conns atomic.Int32
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("token") != "k" {
			http.Error(w, "no token", 401)
			return
		}
		c, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		var sub map[string]string
		if err := c.ReadJSON(&sub); err != nil || sub["type"] != "subscribe" {
			return
		}
		n := conns.Add(1)
		c.WriteMessage(websocket.TextMessage, []byte(`{"type":"ping"}`))
		c.WriteMessage(websocket.TextMessage, []byte(`{"type":"trade","data":[{"s":"NVDA","p":190,"t":1,"v":1}]}`))
		if n == 1 {
			return // drop the socket
		}
		time.Sleep(time.Second)
	}))
	defer srv.Close()

	var reconnected atomic.Int32
	cl := NewClient(ClientConfig{
		URL: "ws" + strings.TrimPrefix(srv.URL, "http"), Token: "k", Symbols: []string{"NVDA"},
		BackoffBase: 10 * time.Millisecond, BackoffMax: 20 * time.Millisecond,
		OnReconnect: func(time.Time) { reconnected.Add(1) },
	})
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	out := make(chan Batch, 4)
	go cl.Run(ctx, out)
	for i := 0; i < 2; i++ {
		select {
		case b := <-out:
			if b.Trades[0].S != "NVDA" {
				t.Fatalf("batch %+v", b)
			}
		case <-ctx.Done():
			t.Fatal("timed out waiting for trades")
		}
	}
	if reconnected.Load() != 1 || cl.Reconnects.Load() != 1 {
		t.Fatalf("reconnects = %d", cl.Reconnects.Load())
	}
}
