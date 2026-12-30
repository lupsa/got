package got

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestMeter(t *testing.T) {
	var m meter
	at := time.Unix(0, 0)
	add := func(after time.Duration, n uint64) uint64 {
		at = at.Add(after)
		return m.add(at, n)
	}
	for i := 0; i < 100; i++ {
		add(time.Second, 0)
	}
	if got := add(time.Second, 5000); got != 5000 {
		t.Errorf("the time before the start counts: %d", got)
	}
	for i := uint64(1); i <= 20; i++ {
		add(500*time.Millisecond, 5000+i*500)
	}
	if got := add(500*time.Millisecond, 15_500); got != 1000 {
		t.Errorf("steady: %d", got)
	}
	for i := 0; i < 8; i++ {
		add(500*time.Millisecond, 15_500)
	}
	if got := add(500*time.Millisecond, 15_500); got != 0 {
		t.Errorf("stopped: %d", got)
	}
	if len(m.samples) > 10 {
		t.Errorf("keeps %d samples", len(m.samples))
	}
}

func TestEstimatedSize(t *testing.T) {
	whole := func(n int) []part {
		p := make([]part, n)
		for i := range p {
			p[i].whole = true
		}
		return p
	}
	for name, tc := range map[string]struct {
		parts []part
		sizes map[int]int64
		want  uint64
		exact bool
	}{
		"nothing yet":     {whole(10), nil, 0, false},
		"only the init":   {whole(10), map[int]int64{0: 10}, 0, false},
		"some":            {whole(11), map[int]int64{0: 10, 1: 900, 3: 1100}, 10 + 10*1000, false},
		"without init":    {whole(10), map[int]int64{4: 100}, 1000, false},
		"all":             {whole(3), map[int]int64{0: 10, 1: 5, 2: 6}, 21, true},
		"single part":     {whole(1), map[int]int64{0: 10}, 10, true},
		"range and whole": {append([]part{{r: Range{0, 99}}, {r: Range{100, 299}}}, whole(1)...), nil, 500, false},
	} {
		t.Run(name, func(t *testing.T) {
			d := &Download{info: &Info{}, parts: new(partSizes)}
			d.parts.reset(tc.parts)
			for i, n := range tc.sizes {
				d.parts.set(i, n, false)
			}
			if got, exact := d.EstimatedSize(); got != tc.want || exact != tc.exact {
				t.Errorf("got %d, %v, want %d, %v", got, exact, tc.want, tc.exact)
			}
		})
	}
}

// Progress must only grow, and end with everything downloaded and decrypted.
func TestProgress_Decrypt(t *testing.T) {
	useFakeFlux(t, "ok")
	fragmented, _ := fragmentedFile(12, 500_000, false)
	parts := splitFile(fragmented, 6)
	whole := patterned(3_000_000)

	serve := func(length bool) string {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			data := fragmented
			var i int
			if r.URL.Path == "/whole" {
				data = whole
			} else if _, err := fmt.Sscanf(r.URL.Path, "/%d", &i); err == nil {
				data = parts[i]
			}
			if length {
				http.ServeContent(w, r, "x", time.Time{}, bytes.NewReader(data))
				return
			}
			w.Write(data[:1])
			w.(http.Flusher).Flush() // so there is no Content-Length
			w.Write(data[1:])
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}
	list := func(base string) (out []Segment) {
		for i := range parts {
			out = append(out, Segment{URL: fmt.Sprintf("%s/%d", base, i)})
		}
		return out
	}

	for name, tc := range map[string]struct {
		dl   Download
		size int
	}{
		"fragmented":            {Download{URL: serve(true)}, len(fragmented)},
		"not fragmented":        {Download{URL: serve(true) + "/whole"}, len(whole)},
		"list":                  {Download{Segments: list(serve(true))}, len(fragmented)},
		"list of unknown sizes": {Download{Segments: list(serve(false))}, len(fragmented)},
	} {
		t.Run(name, func(t *testing.T) {
			dl := tc.dl
			dl.Keys, dl.Interval, dl.ChunkSize = testKeys, 1, 500_000
			dl.Dest = filepath.Join(t.TempDir(), "out.mp4")

			var size, decrypted uint64
			g := New()
			g.ProgressFunc = func(d *Download) {
				if d.Size() < size || d.Decrypted() < decrypted {
					t.Errorf("went back from %d, %d to %d, %d", size, decrypted, d.Size(), d.Decrypted())
				}
				size, decrypted = d.Size(), d.Decrypted()
				if total, exact := d.EstimatedSize(); exact && total != uint64(tc.size) {
					t.Errorf("size is %d, want %d", total, tc.size)
				}
			}
			if err := g.Do(&dl); err != nil {
				t.Fatal(err)
			}
			out, err := os.Stat(dl.Dest)
			if err != nil {
				t.Fatal(err)
			}
			if size != uint64(tc.size) || decrypted != uint64(out.Size()) {
				t.Errorf("ended with %d of %d downloaded, and %d of %d decrypted", size, tc.size, decrypted, out.Size())
			}
			if done, total := dl.Parts(); done != total || total == 0 {
				t.Errorf("ended with %d of %d parts", done, total)
			}
			if total, exact := dl.EstimatedSize(); total != uint64(tc.size) || !exact {
				t.Errorf("ended with size %d, %v", total, exact)
			}
		})
	}
}

func TestSpeed(t *testing.T) {
	var most uint64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		for i := 0; i < 20; i++ {
			w.Write(make([]byte, 10_000))
			w.(http.Flusher).Flush()
			time.Sleep(20 * time.Millisecond)
		}
	}))
	defer srv.Close()
	g := New()
	g.ProgressFunc = func(d *Download) { atomic.StoreUint64(&most, max(most, d.Speed())) }
	dl := &Download{URL: srv.URL, Dir: t.TempDir(), Interval: 7}
	if err := g.Do(dl); err != nil {
		t.Fatal(err)
	}
	// 500 kB/s at most. The first updates come in quick succession after a burst.
	if got := dl.Speed(); got < 50_000 || got > 1_000_000 {
		t.Errorf("speed is %d", got)
	}
}
