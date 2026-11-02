// Package session is the venue calendar used by the session gate: equity
// rules are skipped when the listing venue is closed, so a stale last price
// after 16:00 ET can never look like a crash.
package session

import "time"

type Kind int

const (
	Regular Kind = iota // fixed open/close in venue time, Mon-Fri
	FX24x5              // Sun 17:00 ET to Fri 17:00 ET
	Always              // 24x7 (crypto)
)

type Calendar struct {
	Venue    string
	Kind     Kind
	Location *time.Location
	Open     time.Duration // offset from local midnight
	Close    time.Duration
}

var newYork = mustLoad("America/New_York")

func mustLoad(name string) *time.Location {
	loc, err := time.LoadLocation(name)
	if err != nil {
		// tzdata is embedded via the time/tzdata import in main; this is
		// only reachable in a broken build.
		panic(err)
	}
	return loc
}

// Default calendars, matching venue_ref seed rows.
var defaults = map[string]Calendar{
	"XNAS":    {Venue: "XNAS", Kind: Regular, Location: newYork, Open: 9*time.Hour + 30*time.Minute, Close: 16 * time.Hour},
	"XNYS":    {Venue: "XNYS", Kind: Regular, Location: newYork, Open: 9*time.Hour + 30*time.Minute, Close: 16 * time.Hour},
	"OTC-FX":  {Venue: "OTC-FX", Kind: FX24x5, Location: newYork},
	"BINANCE": {Venue: "BINANCE", Kind: Always, Location: time.UTC},
}

func For(venue string) Calendar {
	if c, ok := defaults[venue]; ok {
		return c
	}
	return Calendar{Venue: venue, Kind: Always, Location: time.UTC}
}

// InSession reports whether t falls inside the venue's trading session.
// Exchange holidays are not modelled; a holiday simply produces no ticks.
func (c Calendar) InSession(t time.Time) bool {
	switch c.Kind {
	case Always:
		return true
	case FX24x5:
		lt := t.In(c.Location)
		wd, h := lt.Weekday(), lt.Hour()
		switch wd {
		case time.Saturday:
			return false
		case time.Sunday:
			return h >= 17
		case time.Friday:
			return h < 17
		}
		return true
	}
	lt := t.In(c.Location)
	if wd := lt.Weekday(); wd == time.Saturday || wd == time.Sunday {
		return false
	}
	sinceMidnight := lt.Sub(time.Date(lt.Year(), lt.Month(), lt.Day(), 0, 0, 0, 0, c.Location))
	return sinceMidnight >= c.Open && sinceMidnight < c.Close
}

// SinceOpen is the time elapsed since today's open (Regular venues only).
// ok is false for 24-hour venues, which have no cold start to suppress.
func (c Calendar) SinceOpen(t time.Time) (d time.Duration, ok bool) {
	if c.Kind != Regular {
		return 0, false
	}
	lt := t.In(c.Location)
	open := time.Date(lt.Year(), lt.Month(), lt.Day(), 0, 0, 0, 0, c.Location).Add(c.Open)
	return lt.Sub(open), true
}

// MinuteOfSession indexes the same-minute volume baseline (0 = first
// minute after the open). Returns -1 outside a Regular session.
func (c Calendar) MinuteOfSession(t time.Time) int {
	d, ok := c.SinceOpen(t)
	if !ok || d < 0 || !c.InSession(t) {
		return -1
	}
	return int(d / time.Minute)
}
