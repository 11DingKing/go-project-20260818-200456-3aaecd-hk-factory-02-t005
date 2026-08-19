package domain

import "time"

// Clock abstracts time so tests can inject a fake clock and never depend on
// real wall-clock waits.
type Clock interface {
	Now() time.Time
}

// SystemClock returns the real wall clock.
type SystemClock struct{}

func (SystemClock) Now() time.Time { return time.Now() }

// FakeClock is a controllable clock for tests.
type FakeClock struct {
	t time.Time
}

func NewFakeClock(t time.Time) *FakeClock { return &FakeClock{t: t} }

func (f *FakeClock) Now() time.Time { return f.t }

func (f *FakeClock) Advance(d time.Duration) { f.t = f.t.Add(d) }

func (f *FakeClock) Set(t time.Time) { f.t = t }
