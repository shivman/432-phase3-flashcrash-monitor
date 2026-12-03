package agent

import (
	"context"
	"encoding/json"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"

	"flashcrash/internal/hot"
	"flashcrash/internal/model"
)

// Run subscribes to the Redis alerts channel, classifies each alert, and
// writes serving.agent_notes. Failures are logged; the alert path is untouched.
func Run(ctx context.Context, rdb *redis.Client, pool *pgxpool.Pool, log *slog.Logger) error {
	ps := rdb.Subscribe(ctx, hot.AlertsChannel)
	defer ps.Close()
	if _, err := ps.Receive(ctx); err != nil {
		return err
	}
	log.Info("agent layer listening", "channel", hot.AlertsChannel)
	ch := ps.Channel()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case msg, ok := <-ch:
			if !ok {
				return nil
			}
			var a model.Alert
			if err := json.Unmarshal([]byte(msg.Payload), &a); err != nil {
				log.Warn("agent: bad alert json", "err", err)
				continue
			}
			n := Classify(a)
			if err := insertNote(ctx, pool, n); err != nil {
				log.Warn("agent: insert note", "err", err, "symbol", n.Symbol)
				continue
			}
			log.Info("agent note", "symbol", n.Symbol, "label", n.Label, "fake_risk", n.FakeRisk)
		}
	}
}

func insertNote(ctx context.Context, pool *pgxpool.Pool, n Note) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	_, err := pool.Exec(ctx, `
		INSERT INTO serving.agent_notes (
			note_id, alert_id, created_at, symbol, asset_class, label, fake_risk, reason,
			rule_id, severity, metric_value, source_adapter, black_swan_note)
		VALUES ($1::uuid, NULLIF($2,'')::uuid, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)`,
		n.NoteID, n.AlertID, n.CreatedAt, n.Symbol, n.AssetClass, n.Label, n.FakeRisk, n.Reason,
		n.RuleID, n.Severity, n.MetricValue, n.SourceAdapter, n.BlackSwanNote)
	return err
}
