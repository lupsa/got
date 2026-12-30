package got

import (
	"os"
	"sync"
	"sync/atomic"
	"time"
)

// Speed is measured over this much time, so that it doesn't jump with each update.
const speedWindow = 3 * time.Second

// meter measures how fast a counter grows.
type meter struct{ samples []sample }

type sample struct {
	at time.Time
	n  uint64
}

// add takes the current value of the counter, and returns its growth per second.
func (m *meter) add(now time.Time, n uint64) uint64 {
	if n == 0 {
		m.samples = m.samples[:0] // the time before it starts doesn't count
	}
	m.samples = append(m.samples, sample{now, n})
	for len(m.samples) > 2 && now.Sub(m.samples[1].at) >= speedWindow {
		m.samples = m.samples[1:]
	}
	first := m.samples[0]
	ms := now.Sub(first.at).Milliseconds()
	if ms <= 0 || n < first.n {
		return 0
	}
	return (n - first.n) * 1000 / uint64(ms)
}

// Speed returns how many bytes per second were downloaded in the last few seconds.
// It is measured while RunProgress runs, as it does if there is a ProgressFunc.
func (d *Download) Speed() uint64 { return atomic.LoadUint64(&d.speed) }

// Decrypted returns how many bytes have been decrypted. This starts while the
// file is downloading if it is fragmented, and otherwise once it is complete.
func (d *Download) Decrypted() uint64 { return atomic.LoadUint64(&d.decrypted) }

// DecryptSpeed is like Speed, for Decrypted.
func (d *Download) DecryptSpeed() uint64 { return atomic.LoadUint64(&d.decryptSpeed) }

// partSizes keeps track of the parts of a file.
type partSizes struct {
	mu    sync.Mutex
	sizes []int64 // -1 if unknown
	done  int
}

func (p *partSizes) reset(parts []part) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.done = 0
	p.sizes = make([]int64, len(parts))
	for i, part := range parts {
		p.sizes[i] = -1
		if !part.whole {
			p.sizes[i] = part.r.End - part.r.Start + 1
		}
	}
}

// set records the size of a part, and whether it is complete.
func (p *partSizes) set(i int, size int64, done bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.sizes[i] = size
	if done {
		p.done++
	}
}

// Parts returns how many parts are downloaded, and how many there are. Both are 0
// for a plain download.
func (d *Download) Parts() (done, total int) {
	if d.parts == nil {
		return 0, 0
	}
	d.parts.mu.Lock()
	defer d.parts.mu.Unlock()
	return d.parts.done, len(d.parts.sizes)
}

// EstimatedSize returns the size of the file, or 0 if there is nothing to go by.
//
// The size of a file that is stored in pieces is only known once all of them have
// been requested. Until then, it is estimated from those that have, and exact is
// false.
func (d *Download) EstimatedSize() (size uint64, exact bool) {
	if d.info.Size > 0 {
		return d.info.Size, true
	}

	d.parts.mu.Lock()
	defer d.parts.mu.Unlock()

	var sum, known, others, unknown int64
	for i, n := range d.parts.sizes {
		if n < 0 {
			unknown++
			continue
		}
		sum += n
		// The first part is often a tiny init segment, not like the others.
		if i > 0 {
			others += n
			known++
		}
	}
	switch {
	case sum == 0:
		return 0, false
	case unknown == 0:
		return uint64(sum), true
	case known == 0:
		return 0, false
	}
	return uint64(sum + others/known*unknown), false
}

// watchSize keeps n at the size of a file that another process writes, until stop
// is called.
func watchSize(path string, n *uint64) (stop func()) {
	quit, done := make(chan struct{}), make(chan struct{})
	update := func() {
		if st, err := os.Stat(path); err == nil {
			atomic.StoreUint64(n, uint64(st.Size()))
		}
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-quit:
				update()
				return
			case <-ticker.C:
				update()
			}
		}
	}()
	return func() {
		close(quit)
		<-done
	}
}
