package session

import (
	"testing"
	"time"
)

func TestEquitySession(t *testing.T) {
	c := For("XNAS")
	ny := c.Location
	cases := []struct {
		at   time.Time
		want bool
	}{
		{time.Date(2026, 11, 2, 9, 29, 59, 0, ny), false}, // Monday pre-open
		{time.Date(2026, 11, 2, 9, 30, 0, 0, ny), true},
		{time.Date(2026, 11, 2, 15, 59, 59, 0, ny), true},
		{time.Date(2026, 11, 2, 16, 0, 0, 0, ny), false},
		{time.Date(2026, 11, 7, 11, 0, 0, 0, ny), false}, // Saturday
	}
	for _, tc := range cases {
		if got := c.InSession(tc.at); got != tc.want {
			t.Errorf("%v: got %v want %v", tc.at, got, tc.want)
		}
	}
	// 20:00 IST on a weekday is 09:30 ET in winter: the open.
	ist, _ := time.LoadLocation("Asia/Kolkata")
	if !c.InSession(time.Date(2026, 11, 3, 20, 0, 0, 0, ist)) {
		t.Error("20:00 IST 3 Nov should be the US open")
	}
	if m := c.MinuteOfSession(time.Date(2026, 11, 2, 9, 41, 0, 0, ny)); m != 11 {
		t.Errorf("minute of session = %d", m)
	}
}

func TestFXAndCrypto(t *testing.T) {
	fx := For("OTC-FX")
	ny := fx.Location
	if fx.InSession(time.Date(2026, 11, 7, 12, 0, 0, 0, ny)) {
		t.Error("FX closed on Saturday")
	}
	if !fx.InSession(time.Date(2026, 11, 8, 18, 0, 0, 0, ny)) {
		t.Error("FX opens Sunday 17:00 ET")
	}
	if !For("BINANCE").InSession(time.Date(2026, 11, 7, 3, 0, 0, 0, time.UTC)) {
		t.Error("crypto is 24x7")
	}
	if _, ok := For("BINANCE").SinceOpen(time.Now()); ok {
		t.Error("24x7 venues have no open")
	}
}
