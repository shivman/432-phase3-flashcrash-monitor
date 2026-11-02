package store

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"flashcrash/internal/detect"
)

// RefreshingBaseline serves the same-minute volume baseline to detector
// workers and reloads it from the database in the background.
type RefreshingBaseline struct {
	cur atomic.Pointer[detect.StaticBaseline]
}

func (b *RefreshingBaseline) SameMinute(sym string, m int) (float64, bool) {
	p := b.cur.Load()
	if p == nil {
		return 0, false
	}
	return p.SameMinute(sym, m)
}

func (b *RefreshingBaseline) Run(ctx context.Context, pool *pgxpool.Pool, days int, every time.Duration, log *slog.Logger) {
	load := func() {
		lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		defer cancel()
		m, err := LoadBaseline(lctx, pool, days)
		if err != nil {
			log.Warn("baseline load failed; volume rule uses v1 condition", "err", err)
			return
		}
		b.cur.Store(&m)
		log.Info("same-minute volume baseline loaded", "symbols", len(m), "days", days)
	}
	load()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			load()
		}
	}
}
