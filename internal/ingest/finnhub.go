// Package ingest holds the Finnhub WebSocket client and the ingress queue.
// The same client talks to wss://ws.finnhub.io in live mode and to the
// simulator (which speaks the Finnhub protocol) when no key is configured,
// so the demo exercises exactly the production code path.
package ingest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net/url"
	"sync/atomic"
	"time"

	"github.com/gorilla/websocket"
)

// Trade is one element of a Finnhub "trade" message.
type Trade struct {
	S string   `json:"s"`
	P float64  `json:"p"`
	T int64    `json:"t"` // unix ms
	V float64  `json:"v"`
	C []string `json:"c"`
}

type message struct {
	Type string            `json:"type"`
	Data []json.RawMessage `json:"data"`
	Msg  string            `json:"msg"`
}

// Batch is what the client hands downstream: the trades of one frame plus
// the receive time stamped as soon as the frame was read.
type Batch struct {
	Received time.Time
	Trades   []Trade
	Raw      []json.RawMessage // same order as Trades
}

type ClientConfig struct {
	URL         string // ws://simulator:8090/ws or wss://ws.finnhub.io
	Token       string // empty in simulator mode
	Symbols     []string
	ReadTimeout time.Duration // heartbeat: no frame for this long => reconnect
	BackoffBase time.Duration
	BackoffMax  time.Duration
	OnReconnect func(at time.Time) // called after every successful re-subscribe
	Logger      *slog.Logger
}

type Client struct {
	cfg        ClientConfig
	Reconnects atomic.Int64
	Frames     atomic.Int64
	Connected  atomic.Bool
}

func NewClient(cfg ClientConfig) *Client {
	if cfg.ReadTimeout == 0 {
		cfg.ReadTimeout = 30 * time.Second
	}
	if cfg.BackoffBase == 0 {
		cfg.BackoffBase = 500 * time.Millisecond
	}
	if cfg.BackoffMax == 0 {
		cfg.BackoffMax = 30 * time.Second
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	return &Client{cfg: cfg}
}

// Backoff returns the delay before attempt n (0-based): exponential with
// full jitter, capped. Full jitter spreads a fleet of reconnecting clients
// so they do not stampede the vendor together.
func Backoff(n int, base, max time.Duration) time.Duration {
	d := base << min(n, 16)
	if d <= 0 || d > max {
		d = max
	}
	return time.Duration(rand.Int64N(int64(d)) + 1)
}

// Run keeps one socket open until ctx ends, reconnecting with backoff.
func (c *Client) Run(ctx context.Context, out chan<- Batch) error {
	attempt := 0
	first := true
	for ctx.Err() == nil {
		start := time.Now()
		err := c.session(ctx, out, first)
		c.Connected.Store(false)
		if ctx.Err() != nil {
			return nil
		}
		first = false
		if time.Since(start) > time.Minute {
			attempt = 0 // a long healthy session resets the backoff
		}
		wait := Backoff(attempt, c.cfg.BackoffBase, c.cfg.BackoffMax)
		attempt++
		c.cfg.Logger.Warn("websocket closed, reconnecting", "err", err, "attempt", attempt, "wait", wait.Round(time.Millisecond))
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(wait):
		}
	}
	return nil
}

func (c *Client) dialURL() (string, error) {
	u, err := url.Parse(c.cfg.URL)
	if err != nil {
		return "", err
	}
	if c.cfg.Token != "" {
		q := u.Query()
		q.Set("token", c.cfg.Token)
		u.RawQuery = q.Encode()
	}
	return u.String(), nil
}

func (c *Client) session(ctx context.Context, out chan<- Batch, first bool) error {
	addr, err := c.dialURL()
	if err != nil {
		return err
	}
	dialer := websocket.Dialer{HandshakeTimeout: 10 * time.Second}
	conn, resp, err := dialer.DialContext(ctx, addr, nil)
	if err != nil {
		if resp != nil {
			return fmt.Errorf("dial: %w (http %d)", err, resp.StatusCode)
		}
		return fmt.Errorf("dial: %w", err)
	}
	defer conn.Close()

	// Close the socket when ctx ends so ReadMessage unblocks.
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()

	for _, s := range c.cfg.Symbols {
		if err := conn.WriteJSON(map[string]string{"type": "subscribe", "symbol": s}); err != nil {
			return fmt.Errorf("subscribe %s: %w", s, err)
		}
	}
	c.Connected.Store(true)
	if !first {
		c.Reconnects.Add(1)
		if c.cfg.OnReconnect != nil {
			c.cfg.OnReconnect(time.Now())
		}
	}
	c.cfg.Logger.Info("websocket subscribed", "symbols", len(c.cfg.Symbols), "reconnect", !first)

	// Protocol-level pings from the server are answered by gorilla's default
	// handler; any frame (trade or {"type":"ping"}) extends the deadline.
	for {
		conn.SetReadDeadline(time.Now().Add(c.cfg.ReadTimeout))
		_, data, err := conn.ReadMessage()
		if err != nil {
			return err
		}
		recv := time.Now()
		c.Frames.Add(1)
		b, err := Parse(data, recv)
		if err != nil {
			var ve *VendorError
			if errors.As(err, &ve) {
				c.cfg.Logger.Error("finnhub error message", "msg", ve.Msg)
			}
			continue
		}
		if len(b.Trades) == 0 {
			continue
		}
		select {
		case out <- b:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

type VendorError struct{ Msg string }

func (e *VendorError) Error() string { return "finnhub: " + e.Msg }

// Parse decodes one frame. Pings return an empty batch.
func Parse(data []byte, recv time.Time) (Batch, error) {
	var m message
	if err := json.Unmarshal(data, &m); err != nil {
		return Batch{}, err
	}
	switch m.Type {
	case "trade":
		b := Batch{Received: recv, Trades: make([]Trade, 0, len(m.Data)), Raw: make([]json.RawMessage, 0, len(m.Data))}
		for _, raw := range m.Data {
			var t Trade
			if err := json.Unmarshal(raw, &t); err != nil {
				continue
			}
			b.Trades = append(b.Trades, t)
			b.Raw = append(b.Raw, raw)
		}
		return b, nil
	case "ping":
		return Batch{Received: recv}, nil
	case "error":
		return Batch{}, &VendorError{Msg: m.Msg}
	}
	return Batch{Received: recv}, nil
}
