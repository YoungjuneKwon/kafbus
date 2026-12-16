package limiter

import (
	"testing"
	"time"
)

func TestDisabled(t *testing.T) {
	l := New(0)
	if l.Enabled() {
		t.Fatalf("zero rps should be disabled")
	}
	for i := 0; i < 100; i++ {
		if ok, _ := l.Allow("key"); !ok {
			t.Fatalf("disabled limiter refused a request")
		}
	}
	var nilLimiter *Limiter
	if nilLimiter.Enabled() {
		t.Fatalf("nil limiter should be disabled")
	}
	if ok, _ := nilLimiter.Allow("x"); !ok {
		t.Fatalf("nil limiter refused a request")
	}
}

func TestBurstAndRefill(t *testing.T) {
	l := New(10)
	now := time.Unix(1700000000, 0)
	l.now = func() time.Time { return now }

	allowed := 0
	for i := 0; i < 20; i++ {
		if ok, _ := l.Allow("key"); ok {
			allowed++
		}
	}
	if allowed != 10 {
		t.Fatalf("allowed = %d, want 10 (the burst)", allowed)
	}
	ok, wait := l.Allow("key")
	if ok || wait <= 0 {
		t.Fatalf("over budget allowed = %v wait = %s", ok, wait)
	}

	// a second later one token is back
	now = now.Add(time.Second)
	if ok, _ := l.Allow("key"); !ok {
		t.Fatalf("token was not refilled")
	}
	// other keys are independent
	if ok, _ := l.Allow("other"); !ok {
		t.Fatalf("independent key refused")
	}
}
