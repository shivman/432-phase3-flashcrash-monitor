package api

import (
	"context"

	"github.com/redis/go-redis/v9"

	"flashcrash/internal/hot"
)

// RedisHot adapts a go-redis client to the Hot interface.
type RedisHot struct{ RDB *redis.Client }

func (h RedisHot) Ping(ctx context.Context) error { return h.RDB.Ping(ctx).Err() }

func (h RedisHot) Prices(ctx context.Context) (map[string]map[string]string, error) {
	return hot.Prices(ctx, h.RDB)
}

func (h RedisHot) Subscribe(ctx context.Context) (<-chan string, func(), error) {
	ps := h.RDB.Subscribe(ctx, hot.AlertsChannel)
	if _, err := ps.Receive(ctx); err != nil {
		ps.Close()
		return nil, nil, err
	}
	out := make(chan string, 64)
	go func() {
		defer close(out)
		for m := range ps.Channel() {
			select {
			case out <- m.Payload:
			default: // slow browser: drop rather than block Redis
			}
		}
	}()
	return out, func() { ps.Close() }, nil
}
