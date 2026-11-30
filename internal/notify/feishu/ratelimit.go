package feishu

import (
	"context"
	"sync"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// DualWindowLimiter enforces both per-second and per-minute sliding rate limits across all outgoing Feishu requests.
type DualWindowLimiter struct {
	clock     model.Clock
	perSecond int
	perMinute int

	// turnCh serializes waiting callers in FIFO order.
	turnCh chan struct{}

	mu            sync.Mutex
	secTimestamps []time.Time
	minTimestamps []time.Time
}

// NewDualWindowLimiter creates a DualWindowLimiter backed by clock.
func NewDualWindowLimiter(clock model.Clock, perSecond, perMinute int) *DualWindowLimiter {
	if clock == nil {
		clock = model.NewRealClock()
	}
	ch := make(chan struct{}, 1)
	ch <- struct{}{}
	return &DualWindowLimiter{
		clock:     clock,
		perSecond: max(1, perSecond),
		perMinute: max(1, perMinute),
		turnCh:    ch,
	}
}

// Wait blocks until a slot is available in both 1s and 1m windows or ctx is cancelled.
func (l *DualWindowLimiter) Wait(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case tok := <-l.turnCh:
		defer func() { l.turnCh <- tok }()
	}

	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		waitDur, ok := l.tryAcquire()
		if ok {
			return nil
		}
		timer := l.clock.NewTimer(waitDur)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C():
		}
	}
}

func (l *DualWindowLimiter) tryAcquire() (time.Duration, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.clock.Now()
	secCutoff := now.Add(-time.Second)
	minCutoff := now.Add(-time.Minute)

	l.secTimestamps = pruneExpired(l.secTimestamps, secCutoff)
	l.minTimestamps = pruneExpired(l.minTimestamps, minCutoff)

	if len(l.secTimestamps) < l.perSecond && len(l.minTimestamps) < l.perMinute {
		l.secTimestamps = append(l.secTimestamps, now)
		l.minTimestamps = append(l.minTimestamps, now)
		return 0, true
	}

	var readyAt time.Time
	if len(l.secTimestamps) >= l.perSecond {
		secReady := l.secTimestamps[0].Add(time.Second)
		if secReady.After(readyAt) {
			readyAt = secReady
		}
	}
	if len(l.minTimestamps) >= l.perMinute {
		minReady := l.minTimestamps[0].Add(time.Minute)
		if minReady.After(readyAt) {
			readyAt = minReady
		}
	}
	waitDur := readyAt.Sub(now)
	if waitDur <= 0 {
		waitDur = time.Millisecond
	}
	return waitDur, false
}

func pruneExpired(ts []time.Time, cutoff time.Time) []time.Time {
	idx := 0
	for idx < len(ts) && !ts[idx].After(cutoff) {
		idx++
	}
	if idx == 0 {
		return ts
	}
	return append(ts[:0], ts[idx:]...)
}
