package delivery

import (
	"net/http"
	"net/netip"
	"testing"
	"time"
)

func TestBackoffGrowsUntilTheLimit(t *testing.T) {
	const base, limit = 5 * time.Second, time.Hour
	for attempt := 1; attempt <= 200; attempt++ {
		full := limit
		if attempt <= 10 {
			full = min(base<<(attempt-1), limit)
		}
		if got := backoff(attempt, base, limit); got < full/2 || got > full {
			t.Fatalf("attempt %d waited %s, want between %s and %s", attempt, got, full/2, full)
		}
	}
}

func TestRetryAfter(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	for _, tc := range []struct {
		status int
		value  string
		want   time.Duration
	}{
		{429, "30", 30 * time.Second},
		{503, now.Add(time.Minute).UTC().Format(http.TimeFormat), time.Minute},
		{500, "30", 0},
		{429, "-5", 0},
		{429, "soon", 0},
	} {
		if got := retryAfter(tc.status, http.Header{"Retry-After": {tc.value}}, now); got != tc.want {
			t.Errorf("%d %q: got %s, want %s", tc.status, tc.value, got, tc.want)
		}
	}
}

func TestIsPublic(t *testing.T) {
	for ip, want := range map[string]bool{
		"8.8.8.8": true, "2606:4700::1111": true,
		"127.0.0.1": false, "10.0.0.1": false, "192.168.0.1": false, "169.254.169.254": false,
		"100.64.0.1": false, "0.0.0.0": false, "::1": false, "fd00::1": false, "fe80::1": false,
		"::ffff:127.0.0.1": false, "64:ff9b::7f00:1": false, "64:ff9b::a00:1%eth0": false,
	} {
		if got := isPublic(netip.MustParseAddr(ip)); got != want {
			t.Errorf("%s: got %v, want %v", ip, got, want)
		}
	}
}
