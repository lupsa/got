package got

import (
	"context"
	"sync"
	"time"
)

// How many connections are best depends on the way to the server. A proxy often
// slows down each one, so that more are faster. Others allow only a few, and refuse
// the rest.

const (
	// Where to stop if nobody has set the number of connections.
	maxAutoConnections = 64

	// More connections must be this much faster, in percent, to be kept.
	minSpeedup = 20
)

// Variables, so that tests don't have to wait.
var (
	tuneSettle = time.Second // for new connections to get going
	tuneWindow = time.Second // to measure the speed
)

// slots limits how many requests run at the same time.
type slots struct {
	mu      sync.Mutex
	wake    chan struct{} // closed when there may be a free slot
	limit   int
	max     int
	used    int
	waiting int
	again   int // those waiting that had a slot before, and go first

	refusals  int
	successes int  // since the last change
	patience  int  // how many rounds of successes it takes to try one more
	grown     bool // one more has been tried since the last refusal
}

func newSlots(limit, max int) *slots {
	return &slots{limit: limit, max: max, patience: 1, wake: make(chan struct{})}
}

func (s *slots) changed() {
	close(s.wake)
	s.wake = make(chan struct{})
}

// acquire waits for a free slot. If ctx ends first, the caller must release the
// slot all the same.
func (s *slots) acquire(ctx context.Context, again bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if again {
		s.again++
		defer func() { s.again-- }()
	}
	s.waiting++
	defer func() { s.waiting--; s.used++ }()

	for ctx.Err() == nil && (s.used >= s.limit || s.again > 0 && !again) {
		wake := s.wake
		s.mu.Unlock()
		select {
		case <-wake:
		case <-ctx.Done():
		}
		s.mu.Lock()
	}
	return ctx.Err()
}

func (s *slots) release(ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.used--
	if ok {
		s.successes++
	}
	// After a refusal, see now and then if there is room for one more.
	if s.refusals > 0 && s.limit < s.max && s.successes >= s.patience*s.limit {
		s.limit++
		s.successes, s.grown = 0, true
	}
	s.changed()
}

// refused gives up a slot for good, after its request was turned away. It returns
// false if there are no other requests that could be the reason.
func (s *slots) refused() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.used <= 1 {
		return false
	}
	s.used--
	s.limit = min(s.limit, s.used)
	s.refusals++
	s.successes = 0
	if s.grown {
		s.patience, s.grown = min(2*s.patience, 8), false
	}
	s.changed()
	return true
}

// double doubles the limit if that could help, and returns the old one.
func (s *slots) double() (old int, ok bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.waiting == 0 || s.limit >= s.max || s.refusals > 0 {
		return 0, false
	}
	old = s.limit
	s.limit = min(2*s.limit, s.max)
	s.changed()
	return old, true
}

// reduce goes back to a lower limit. Requests that are running already go on.
func (s *slots) reduce(limit int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.limit = min(s.limit, limit)
}

type slotsKey struct{}

// slotsOf returns the slots that the request with this context has one of, or nil.
func slotsOf(ctx context.Context) *slots {
	s, _ := ctx.Value(slotsKey{}).(*slots)
	return s
}

// tune looks for the best number of connections: it opens more as long as that makes
// the download faster. speed measures that, and returns false once it has ended.
func (s *slots) tune(speed func() (perSecond float64, ok bool)) {
	before, ok := speed()
	for ok {
		var old int
		if old, ok = s.double(); !ok {
			return
		}
		var after float64
		if after, ok = speed(); ok && after < before*(100+minSpeedup)/100 {
			s.reduce(old)
			return
		}
		logDebug("More connections are faster", "before", old, "speed", after)
		before = after
	}
}

// measureSpeed returns the speed of the next moments, once new connections have got
// going, or false if ctx ends.
func (d *Download) measureSpeed(ctx context.Context) (perSecond float64, ok bool) {
	wait := func(t time.Duration) bool {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(t):
			return true
		}
	}
	if !wait(tuneSettle) {
		return 0, false
	}
	start, size := time.Now(), d.Size()
	if !wait(tuneWindow) {
		return 0, false
	}
	return float64(d.Size()-size) / time.Since(start).Seconds(), true
}
