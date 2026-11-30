package clocktest

import (
	"cmp"
	"context"
	"slices"
	"sync"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// FakeClock is a deterministic thread-safe Clock for unit and integration tests.
type FakeClock struct {
	mu      sync.Mutex
	now     time.Time
	timers  []*fakeTimer
	changed chan struct{}
}

// NewFakeClock creates a FakeClock starting at initial.
func NewFakeClock(initial time.Time) *FakeClock {
	return &FakeClock{
		now:     initial,
		changed: make(chan struct{}),
	}
}

// Now returns the current simulated time.
func (fc *FakeClock) Now() time.Time {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.now
}

// Set sets the simulated time and fires any timers whose deadline has passed.
func (fc *FakeClock) Set(t time.Time) int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if t.Before(fc.now) {
		fc.now = t
		return 0
	}
	return fc.advanceLocked(t)
}

// Advance moves the simulated clock forward by d and fires all due timers in deadline order.
func (fc *FakeClock) Advance(d time.Duration) int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	return fc.advanceLocked(fc.now.Add(d))
}

func (fc *FakeClock) advanceLocked(target time.Time) int {
	fired := 0
	for {
		var next *fakeTimer
		for _, t := range fc.timers {
			if !t.active {
				continue
			}
			if t.deadline.After(target) {
				continue
			}
			if next == nil || t.deadline.Before(next.deadline) || (t.deadline.Equal(next.deadline) && t.id < next.id) {
				next = t
			}
		}
		if next == nil {
			break
		}
		fc.now = next.deadline
		next.active = false
		drainTimerChan(next.ch)
		next.ch <- fc.now
		fired++
	}
	fc.now = target
	fc.notifyLocked()
	return fired
}

// ActiveTimers returns the number of unfired active timers.
func (fc *FakeClock) ActiveTimers() int {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	count := 0
	for _, t := range fc.timers {
		if t.active {
			count++
		}
	}
	return count
}

// WaitForActiveTimers blocks until at least minActive timers are registered or ctx is cancelled.
func (fc *FakeClock) WaitForActiveTimers(ctx context.Context, minActive int) error {
	for {
		fc.mu.Lock()
		count := 0
		for _, t := range fc.timers {
			if t.active {
				count++
			}
		}
		ch := fc.changed
		fc.mu.Unlock()
		if count >= minActive {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ch:
		}
	}
}

// NewTimer registers a deterministic timer on FakeClock.
func (fc *FakeClock) NewTimer(d time.Duration) model.Timer {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	ft := &fakeTimer{
		clock: fc,
		id:    len(fc.timers) + 1,
		ch:    make(chan time.Time, 1),
	}
	fc.timers = append(fc.timers, ft)
	ft.resetLocked(d)
	fc.notifyLocked()
	return ft
}

func (fc *FakeClock) notifyLocked() {
	close(fc.changed)
	fc.changed = make(chan struct{})
}

type fakeTimer struct {
	clock    *FakeClock
	id       int
	deadline time.Time
	active   bool
	ch       chan time.Time
}

func (ft *fakeTimer) C() <-chan time.Time {
	return ft.ch
}

func (ft *fakeTimer) Stop() bool {
	ft.clock.mu.Lock()
	defer ft.clock.mu.Unlock()
	wasActive := ft.active
	ft.active = false
	drainTimerChan(ft.ch)
	ft.clock.notifyLocked()
	return wasActive
}

func (ft *fakeTimer) Reset(d time.Duration) bool {
	ft.clock.mu.Lock()
	defer ft.clock.mu.Unlock()
	wasActive := ft.active
	ft.resetLocked(d)
	ft.clock.notifyLocked()
	return wasActive
}

func (ft *fakeTimer) resetLocked(d time.Duration) {
	drainTimerChan(ft.ch)
	if d <= 0 {
		ft.active = false
		ft.deadline = ft.clock.now
		ft.ch <- ft.clock.now
		return
	}
	ft.active = true
	ft.deadline = ft.clock.now.Add(d)
	slices.SortFunc(ft.clock.timers, func(a, b *fakeTimer) int {
		if c := a.deadline.Compare(b.deadline); c != 0 {
			return c
		}
		return cmp.Compare(a.id, b.id)
	})
}

func drainTimerChan(ch chan time.Time) {
	select {
	case <-ch:
	default:
	}
}
