package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestFeedSelection(t *testing.T) {
	t.Setenv("FINNHUB_API_KEY", "")
	t.Setenv("FINNHUB_API_KEY_FILE", "")
	c := Load()
	if c.Live() || c.Adapter() != "simulator" || c.IngestURL() != c.SimURL || c.Gate() {
		t.Fatalf("no key should mean simulator, ungated: %+v", c)
	}
	f := filepath.Join(t.TempDir(), "key")
	os.WriteFile(f, []byte("abc123\n"), 0o600)
	t.Setenv("FINNHUB_API_KEY_FILE", f)
	c = Load()
	if c.FinnhubKey != "abc123" || !c.Live() || c.Adapter() != "us_finnhub" || !c.Gate() {
		t.Fatalf("key file not honoured: %+v", c)
	}
	t.Setenv("SESSION_GATE", "off")
	if Load().Gate() {
		t.Fatal("SESSION_GATE=off ignored")
	}
}

func TestShardFromHostname(t *testing.T) {
	t.Setenv("SHARD", "")
	t.Setenv("HOSTNAME", "detector-3")
	if Load().ShardIndex() != 3 {
		t.Fatal(Load().ShardIndex())
	}
}
