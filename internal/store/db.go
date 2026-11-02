// Package store is the TimescaleDB side: connection, migrations, the
// batched COPY writer and the read queries used by the API and jobs.
package store

import (
	"context"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"flashcrash/internal/symbols"
	"flashcrash/migrations"
)

// Connect opens a pool, retrying while the database container starts.
func Connect(ctx context.Context, dsn string, log *slog.Logger) (*pgxpool.Pool, error) {
	var lastErr error
	for i := 0; i < 60; i++ {
		pool, err := pgxpool.New(ctx, dsn)
		if err == nil {
			if err = pool.Ping(ctx); err == nil {
				return pool, nil
			}
			pool.Close()
		}
		lastErr = err
		if i%5 == 0 {
			log.Info("waiting for database", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(time.Second):
		}
	}
	return nil, fmt.Errorf("database not reachable: %w", lastErr)
}

// Migrate applies embedded migrations in file-name order, once each.
func Migrate(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) error {
	if _, err := pool.Exec(ctx, `CREATE TABLE IF NOT EXISTS public.schema_migrations (
		version TEXT PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT now())`); err != nil {
		return err
	}
	files, err := fs.Glob(migrations.FS, "*.sql")
	if err != nil {
		return err
	}
	sort.Strings(files)
	for _, f := range files {
		var done bool
		if err := pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM public.schema_migrations WHERE version=$1)`, f).Scan(&done); err != nil {
			return err
		}
		if done {
			continue
		}
		sql, _ := migrations.FS.ReadFile(f)
		tx, err := pool.Begin(ctx)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			tx.Rollback(ctx)
			return fmt.Errorf("%s: %w", f, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO public.schema_migrations (version) VALUES ($1)`, f); err != nil {
			tx.Rollback(ctx)
			return err
		}
		if err := tx.Commit(ctx); err != nil {
			return err
		}
		log.Info("migration applied", "file", f)
	}
	return nil
}

// SeedInstruments upserts the allow-list into clean.instrument_ref and
// marks anything not in it inactive.
func SeedInstruments(ctx context.Context, pool *pgxpool.Pool, list []symbols.Instrument) error {
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `UPDATE clean.instrument_ref SET active = false`); err != nil {
		return err
	}
	for _, in := range list {
		if _, err := tx.Exec(ctx, `
			INSERT INTO clean.instrument_ref (symbol, asset_class, vendor_symbol, venue_code, listing_exchange, active)
			VALUES ($1,$2,$3,$4,$5,true)
			ON CONFLICT (symbol) DO UPDATE SET asset_class=EXCLUDED.asset_class, vendor_symbol=EXCLUDED.vendor_symbol,
			  venue_code=EXCLUDED.venue_code,
			  listing_exchange=COALESCE(clean.instrument_ref.listing_exchange, EXCLUDED.listing_exchange),
			  active=true`,
			in.Symbol, string(in.AssetClass), in.VendorSymbol, in.VenueCode, nullIfEmpty(in.ListingExchange)); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func nullIfEmpty(s string) any {
	if s == "" {
		return nil
	}
	return s
}
