// Package limiter provides a small per-key token bucket limiter used for the
// configurable request rate limit (GW-REST-6).
package limiter

import (
	"sync"
	"time"
)

type bucket struct {
	tokens float64
	last   time.Time
}

// Limiter rate limits keys (requester tokens or client addresses).
type Limiter struct {
	mu      sync.Mutex
	rps     float64
	burst   float64
	buckets map[string]*bucket
	now     func() time.Time
}

// New returns a limiter allowing rps requests per second with a burst of rps
// (at least 1). rps <= 0 disables limiting.
func New(rps float64) *Limiter {
	burst := rps
	if burst < 1 {
		burst = 1
	}
	return &Limiter{rps: rps, burst: burst, buckets: map[string]*bucket{}, now: time.Now}
}

// Enabled reports whether limiting is active.
func (l *Limiter) Enabled() bool { return l != nil && l.rps > 0 }

// Allow consumes one token for key. When the key is over its budget the
// returned duration is how long until the next token is available.
func (l *Limiter) Allow(key string) (bool, time.Duration) {
	if !l.Enabled() {
		return true, 0
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	b, ok := l.buckets[key]
	if !ok {
		b = &bucket{tokens: l.burst, last: now}
		l.buckets[key] = b
		if len(l.buckets) > 10000 {
			l.pruneLocked(now)
		}
	}
	elapsed := now.Sub(b.last).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * l.rps
		if b.tokens > l.burst {
			b.tokens = l.burst
		}
		b.last = now
	}
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	missing := 1 - b.tokens
	wait := time.Duration(missing / l.rps * float64(time.Second))
	if wait <= 0 {
		wait = time.Millisecond
	}
	return false, wait
}

func (l *Limiter) pruneLocked(now time.Time) {
	for k, b := range l.buckets {
		if now.Sub(b.last) > time.Minute {
			delete(l.buckets, k)
		}
	}
}
