package archive

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestRoundTrip(t *testing.T) {
	day := time.Date(2026, 11, 2, 0, 0, 0, 0, time.UTC)
	path := PartitionPath(t.TempDir(), day)
	if filepath.Base(filepath.Dir(path)) != "date=2026-11-02" {
		t.Fatal(path)
	}
	os.MkdirAll(filepath.Dir(path), 0o755)
	f, _ := os.Create(path)
	i := 0
	n, err := Write(f, func() (Row, bool, error) {
		if i == 10000 {
			return Row{}, false, nil
		}
		i++
		return Row{Symbol: "NVDA", Price: 190 + float64(i)/1000, Size: 100, ExchangeTS: day.Add(time.Duration(i) * time.Millisecond),
			IngestTS: day, IngestSeq: int64(i), Conditions: []string{"1"}, SourceAdapter: "simulator", TSQuality: "ok"}, true, nil
	})
	f.Close()
	if err != nil || n != 10000 {
		t.Fatal(n, err)
	}
	rows, err := Read(path)
	if err != nil || len(rows) != 10000 {
		t.Fatal(len(rows), err)
	}
	r := rows[9999]
	if r.Symbol != "NVDA" || r.IngestSeq != 10000 || !r.ExchangeTS.Equal(day.Add(10*time.Second)) || r.Conditions[0] != "1" {
		t.Fatalf("%+v", r)
	}
}
