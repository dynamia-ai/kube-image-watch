package model

import "time"

// Timer abstracts time.Timer so time-dependent state machines can be tested deterministically.
type Timer interface {
	C() <-chan time.Time
	Stop() bool
	Reset(d time.Duration) bool
}

// Clock abstracts wall-clock reads and timer creation.
type Clock interface {
	Now() time.Time
	NewTimer(d time.Duration) Timer
}

// RealClock implements Clock using the standard library time package.
type RealClock struct{}

// NewRealClock returns a production Clock backed by the standard library.
func NewRealClock() RealClock {
	return RealClock{}
}

// Now returns the current local time.
func (RealClock) Now() time.Time {
	return time.Now()
}

// NewTimer creates a standard time.Timer wrapped in Timer.
func (RealClock) NewTimer(d time.Duration) Timer {
	return &realTimer{timer: time.NewTimer(d)}
}

type realTimer struct {
	timer *time.Timer
}

func (rt *realTimer) C() <-chan time.Time {
	return rt.timer.C
}

func (rt *realTimer) Stop() bool {
	return rt.timer.Stop()
}

func (rt *realTimer) Reset(d time.Duration) bool {
	return rt.timer.Reset(d)
}
