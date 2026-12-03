package kite

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

var ist = time.FixedZone("IST", 5*3600+30*60)

// TokenCache persists the access token between processes so each command does
// not need a fresh browser login. Kite access tokens are valid until 06:00 IST
// the next morning, so a cached token is used only if it was obtained after
// the most recent 06:00 IST. The file holds a live credential: it is written
// with mode 0600 and should live outside anything replicated off the host.
type TokenCache struct {
	Path   string
	APIKey string           // a token is only reused for the API key it was issued to
	Now    func() time.Time // nil means time.Now; overridden in tests
}

type cachedToken struct {
	APIKey      string    `json:"api_key"`
	AccessToken string    `json:"access_token"`
	ObtainedAt  time.Time `json:"obtained_at"`
}

func (c TokenCache) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

// Load returns the cached token if it exists, belongs to APIKey, and has not
// passed a 06:00 IST expiry since it was obtained.
func (c TokenCache) Load() (string, bool) {
	data, err := os.ReadFile(c.Path)
	if err != nil {
		return "", false
	}
	var t cachedToken
	if json.Unmarshal(data, &t) != nil || t.AccessToken == "" || t.APIKey != c.APIKey {
		return "", false
	}
	if t.ObtainedAt.Before(lastExpiry(c.now())) {
		return "", false
	}
	return t.AccessToken, true
}

// Save records token as obtained now. The write is atomic (temp file + rename)
// so a crash never leaves a truncated cache.
func (c TokenCache) Save(token string) error {
	data, err := json.Marshal(cachedToken{APIKey: c.APIKey, AccessToken: token, ObtainedAt: c.now()})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(c.Path), 0o755); err != nil {
		return fmt.Errorf("token cache: %w", err)
	}
	tmp, err := os.CreateTemp(filepath.Dir(c.Path), ".kite-token-*")
	if err != nil {
		return fmt.Errorf("token cache: %w", err)
	}
	defer func() { _ = os.Remove(tmp.Name()) }() // no-op after a successful rename
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("token cache: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return fmt.Errorf("token cache: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("token cache: %w", err)
	}
	if err := os.Rename(tmp.Name(), c.Path); err != nil {
		return fmt.Errorf("token cache: %w", err)
	}
	return nil
}

// lastExpiry returns the most recent 06:00 IST at or before now.
func lastExpiry(now time.Time) time.Time {
	n := now.In(ist)
	six := time.Date(n.Year(), n.Month(), n.Day(), 6, 0, 0, 0, ist)
	if n.Before(six) {
		six = six.AddDate(0, 0, -1)
	}
	return six
}
