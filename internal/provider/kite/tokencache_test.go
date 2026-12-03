package kite

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func cacheAt(t *testing.T, now *time.Time) TokenCache {
	t.Helper()
	return TokenCache{
		Path:   filepath.Join(t.TempDir(), "kite-token.json"),
		APIKey: "key-1",
		Now:    func() time.Time { return *now },
	}
}

func TestTokenCache_ReusedUntilNext6AMIST(t *testing.T) {
	now := time.Date(2026, 12, 2, 8, 0, 0, 0, ist) // obtained at 08:00 IST
	c := cacheAt(t, &now)
	if err := c.Save("tok-a"); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		at   time.Time
		want bool
	}{
		{time.Date(2026, 12, 2, 23, 0, 0, 0, ist), true},  // same day, later run
		{time.Date(2026, 12, 3, 5, 59, 0, 0, ist), true},  // before the 06:00 expiry
		{time.Date(2026, 12, 3, 6, 0, 0, 0, ist), false},  // expired at 06:00 IST
		{time.Date(2026, 12, 3, 10, 0, 0, 0, ist), false}, // next day's run must log in
	} {
		now = tc.at
		tok, ok := c.Load()
		if ok != tc.want || (ok && tok != "tok-a") {
			t.Errorf("Load at %s: got (%q, %v), want reuse=%v", tc.at.Format(time.RFC3339), tok, ok, tc.want)
		}
	}
}

func TestTokenCache_ObtainedBefore6AMExpiresAt6AM(t *testing.T) {
	now := time.Date(2026, 12, 3, 2, 0, 0, 0, ist) // 02:00 IST: token expires at 06:00 today
	c := cacheAt(t, &now)
	_ = c.Save("tok-early")
	now = time.Date(2026, 12, 3, 7, 0, 0, 0, ist)
	if _, ok := c.Load(); ok {
		t.Error("a token obtained at 02:00 IST must not be reused after 06:00 IST")
	}
}

func TestTokenCache_RejectsOtherAPIKeyAndBadFiles(t *testing.T) {
	now := time.Date(2026, 12, 2, 8, 0, 0, 0, ist)
	c := cacheAt(t, &now)
	if _, ok := c.Load(); ok {
		t.Error("missing file must be a miss")
	}
	_ = c.Save("tok-a")
	other := c
	other.APIKey = "key-2"
	if _, ok := other.Load(); ok {
		t.Error("token issued for another API key must not be reused")
	}
	if err := os.WriteFile(c.Path, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, ok := c.Load(); ok {
		t.Error("corrupt file must be a miss")
	}
}

func TestTokenCache_FileIsPrivate(t *testing.T) {
	now := time.Date(2026, 12, 2, 8, 0, 0, 0, ist)
	c := cacheAt(t, &now)
	if err := c.Save("tok-a"); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(c.Path)
	if err != nil {
		t.Fatal(err)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		t.Errorf("token cache mode: want 0600, got %o", perm)
	}
}
