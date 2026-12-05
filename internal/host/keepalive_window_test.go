package host

import (
	"testing"
	"time"
)

func TestKeepaliveWindow(t *testing.T) {
	cases := []struct {
		in, want time.Duration
	}{
		{0, 6 * time.Second},
		{-time.Second, 6 * time.Second},
		{time.Second, 6 * time.Second},
		{3 * time.Second, 6 * time.Second},
		{5 * time.Second, 10 * time.Second},
		{7*time.Second + 500*time.Millisecond, 15 * time.Second},
		{15 * time.Second, 30 * time.Second},
	}
	for _, c := range cases {
		if got := keepaliveWindow(c.in); got != c.want {
			t.Fatalf("keepaliveWindow(%v) = %v, want %v", c.in, got, c.want)
		}
	}
}

func TestApplyDirectWatchdog(t *testing.T) {
	oldHb := directHeartbeatInterval.Load()
	oldIdle := directUnderlayIdle.Load()
	t.Cleanup(func() {
		directHeartbeatInterval.Store(oldHb)
		directUnderlayIdle.Store(oldIdle)
	})

	applyDirectWatchdog(15 * time.Second)
	if got := time.Duration(directHeartbeatInterval.Load()); got != 15*time.Second {
		t.Fatalf("heartbeat = %v, want 15s", got)
	}
	if got := time.Duration(directUnderlayIdle.Load()); got != 30*time.Second {
		t.Fatalf("idle = %v, want 30s", got)
	}

	applyDirectWatchdog(0)
	if got := time.Duration(directHeartbeatInterval.Load()); got != 3*time.Second {
		t.Fatalf("zero heartbeat = %v, want 3s", got)
	}
	if got := time.Duration(directUnderlayIdle.Load()); got != 6*time.Second {
		t.Fatalf("zero idle = %v, want 6s", got)
	}
}
