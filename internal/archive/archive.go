// Package archive is the batch-layer export (Phase 2 §4.4): one UTC day of
// clean.ticks_clean is written to Parquet under
//
//	<dir>/ticks_clean/date=YYYY-MM-DD/part-0000.parquet
//
// Hive-style partitioning keeps the files readable by DuckDB, Spark or
// pandas without a catalogue. The export runs before the 90-day retention
// policy drops the chunk, so history outlives the hot database.
package archive

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/parquet-go/parquet-go"
)

type Row struct {
	TickID        string    `parquet:"tick_id"`
	Symbol        string    `parquet:"symbol,dict"`
	AssetClass    string    `parquet:"asset_class,dict"`
	Venue         string    `parquet:"venue,dict"`
	Price         float64   `parquet:"price"`
	Size          float64   `parquet:"size"`
	ExchangeTS    time.Time `parquet:"exchange_ts,timestamp(microsecond)"`
	IngestTS      time.Time `parquet:"ingest_ts,timestamp(microsecond)"`
	IngestSeq     int64     `parquet:"ingest_seq"`
	Conditions    []string  `parquet:"conditions,list"`
	SourceAdapter string    `parquet:"source_adapter,dict"`
	TSQuality     string    `parquet:"ts_quality,dict"`
	IsDuplicate   bool      `parquet:"is_duplicate"`
}

// PartitionPath returns the file for a UTC day.
func PartitionPath(dir string, day time.Time) string {
	return filepath.Join(dir, "ticks_clean", "date="+day.UTC().Format("2006-01-02"), "part-0000.parquet")
}

// Write streams rows into a Parquet file in row groups of groupRows.
func Write(w io.Writer, next func() (Row, bool, error)) (int, error) {
	pw := parquet.NewGenericWriter[Row](w, parquet.Compression(&parquet.Zstd))
	buf := make([]Row, 0, 4096)
	n := 0
	flush := func() error {
		if len(buf) == 0 {
			return nil
		}
		if _, err := pw.Write(buf); err != nil {
			return err
		}
		n += len(buf)
		buf = buf[:0]
		return nil
	}
	for {
		r, ok, err := next()
		if err != nil {
			return n, err
		}
		if !ok {
			break
		}
		buf = append(buf, r)
		if len(buf) == cap(buf) {
			if err := flush(); err != nil {
				return n, err
			}
		}
	}
	if err := flush(); err != nil {
		return n, err
	}
	return n, pw.Close()
}

// ExportDay writes one UTC day; the file is written to a temp name and
// renamed so a crashed export never leaves a half file in the partition.
func ExportDay(ctx context.Context, pool *pgxpool.Pool, dir string, day time.Time, log *slog.Logger) (string, int, error) {
	from := time.Date(day.Year(), day.Month(), day.Day(), 0, 0, 0, 0, time.UTC)
	to := from.Add(24 * time.Hour)
	rows, err := pool.Query(ctx, `
		SELECT coalesce(tick_id::text,''), symbol, coalesce(asset_class,''), coalesce(venue,''), price,
		       coalesce(size,0), exchange_ts, ingest_ts, coalesce(ingest_seq,0), coalesce(conditions,'{}'),
		       coalesce(source_adapter,''), coalesce(ts_quality,'ok'), coalesce(is_duplicate,false)
		FROM clean.ticks_clean WHERE exchange_ts >= $1 AND exchange_ts < $2
		ORDER BY symbol, exchange_ts, ingest_seq`, from, to)
	if err != nil {
		return "", 0, err
	}
	defer rows.Close()
	path := PartitionPath(dir, from)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return "", 0, err
	}
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return "", 0, err
	}
	n, err := Write(f, func() (Row, bool, error) {
		if !rows.Next() {
			return Row{}, false, rows.Err()
		}
		var r Row
		err := rows.Scan(&r.TickID, &r.Symbol, &r.AssetClass, &r.Venue, &r.Price, &r.Size, &r.ExchangeTS,
			&r.IngestTS, &r.IngestSeq, &r.Conditions, &r.SourceAdapter, &r.TSQuality, &r.IsDuplicate)
		return r, err == nil, err
	})
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		os.Remove(tmp)
		return "", n, fmt.Errorf("export %s: %w", from.Format("2006-01-02"), err)
	}
	if n == 0 {
		os.Remove(tmp)
		log.Info("archive: no rows", "date", from.Format("2006-01-02"))
		return "", 0, nil
	}
	if err := os.Rename(tmp, path); err != nil {
		return "", n, err
	}
	st, _ := os.Stat(path)
	log.Info("archive written", "path", path, "rows", n, "bytes", st.Size())
	return path, n, nil
}

// Read loads a partition back (used by tests and the RESULTS check).
func Read(path string) ([]Row, error) {
	return parquet.ReadFile[Row](path)
}
