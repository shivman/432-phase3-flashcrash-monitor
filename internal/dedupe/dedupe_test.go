package dedupe

import (
	"testing"
	"time"

	"flashcrash/internal/model"
)

func tk(sym string, ex, in time.Time, p, s float64) *model.Tick {
	return &model.Tick{Symbol: sym, ExchangeTS: ex, IngestTS: in, Price: p, Size: s, Conditions: []string{"1"}}
}

func TestReplayDroppedOnlyAfterReconnect(t *testing.T) {
	f := New(5*time.Second, 15*time.Second)
	base := time.Date(2026, 11, 2, 16, 0, 0, 0, time.UTC)

	// Normal flow: two identical fills in the same millisecond are both kept.
	a := tk("NVDA", base, base, 190.01, 100)
	b := tk("NVDA", base, base.Add(time.Millisecond), 190.01, 100)
	if !f.Check(a) || !f.Check(b) {
		t.Fatal("identical prints outside a reconnect window must be kept")
	}
	if f.Collisions != 1 || f.Dropped != 0 {
		t.Fatalf("collisions=%d dropped=%d", f.Collisions, f.Dropped)
	}

	// Disconnect, reconnect 3 s later, vendor replays the last print.
	re := base.Add(3 * time.Second)
	f.Reconnected(re)
	replay := tk("NVDA", base, re.Add(100*time.Millisecond), 190.01, 100)
	if f.Check(replay) || !replay.IsDuplicate {
		t.Fatal("replayed print inside the window must be flagged")
	}
	fresh := tk("NVDA", re, re.Add(200*time.Millisecond), 190.20, 50)
	if !f.Check(fresh) || fresh.IsDuplicate {
		t.Fatal("new print after reconnect must pass")
	}

	// After the 5 s window the same replay is a counted collision again.
	late := tk("NVDA", base, re.Add(6*time.Second), 190.01, 100)
	if !f.Check(late) || late.IsDuplicate {
		t.Fatal("outside the window duplicates are not dropped")
	}
	if f.Dropped != 1 {
		t.Fatalf("dropped=%d", f.Dropped)
	}
}

func TestDifferentFieldsDifferentFingerprint(t *testing.T) {
	ts := time.Unix(1, 0)
	x := tk("AAPL", ts, ts, 1, 1)
	for _, y := range []*model.Tick{
		tk("MSFT", ts, ts, 1, 1),
		tk("AAPL", ts.Add(time.Millisecond), ts, 1, 1),
		tk("AAPL", ts, ts, 1.01, 1),
		tk("AAPL", ts, ts, 1, 2),
	} {
		if Fingerprint(x) == Fingerprint(y) {
			t.Fatalf("fingerprint collision: %+v vs %+v", x, y)
		}
	}
	y := tk("AAPL", ts, ts, 1, 1)
	y.Conditions = []string{"12"}
	if Fingerprint(x) == Fingerprint(y) {
		t.Fatal("conditions must be part of the fingerprint")
	}
}

func TestMemoryExpiry(t *testing.T) {
	f := New(5*time.Second, 2*time.Second)
	base := time.Unix(1000, 0)
	for i := 0; i < 1000; i++ {
		at := base.Add(time.Duration(i) * 10 * time.Millisecond)
		f.Check(tk("X", at, at, float64(i), 1))
	}
	// 10 s of ticks, 2 s memory: about 200 fingerprints remain.
	if n := len(f.seen); n > 210 {
		t.Fatalf("memory not bounded: %d entries", n)
	}
}
