package delivery

import (
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"
)

// backoff doubles the wait at each attempt up to max. Half of it is random, so that the
// deliveries that failed together do not come back together.
func backoff(attempt int, base, max time.Duration) time.Duration {
	d := max
	if shift := attempt - 1; shift < 32 && base<<shift>>shift == base {
		d = min(base<<shift, max)
	}
	return d/2 + rand.N(d/2+1)
}

// retryAfter reads the wait requested by a 429 or 503 response.
func retryAfter(status int, h http.Header, now time.Time) time.Duration {
	if status != http.StatusTooManyRequests && status != http.StatusServiceUnavailable {
		return 0
	}
	v := h.Get("Retry-After")
	if sec, err := strconv.ParseInt(v, 10, 32); err == nil {
		return time.Duration(max(sec, 0)) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		return max(t.Sub(now), 0)
	}
	return 0
}
