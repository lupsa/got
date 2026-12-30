package got

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// cutWriter drops the connection after a number of bytes.
type cutWriter struct {
	http.ResponseWriter
	left int
}

func (c *cutWriter) Write(b []byte) (int, error) {
	if len(b) < c.left {
		c.left -= len(b)
		return c.ResponseWriter.Write(b)
	}
	c.ResponseWriter.Write(b[:c.left])
	c.ResponseWriter.(http.Flusher).Flush()
	panic(http.ErrAbortHandler)
}

// Every request fails at first, in one of several ways. The result must be right
// all the same, and no byte may be counted twice.
func TestRetry(t *testing.T) {
	stallTimeout = 200 * time.Millisecond
	defer func() { stallTimeout = 30 * time.Second }()
	useFakeFlux(t, "ok")

	enc, clear := fragmentedFile(40, 90_000, false)
	split := splitFile(enc, 10)

	flaky := func(ranges bool) string {
		var mu sync.Mutex
		seen := map[string]int{}
		n := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			data := enc
			var i int
			if _, err := fmt.Sscanf(r.URL.Path, "/%d.mp4", &i); err == nil {
				data = split[i]
			}
			if !ranges {
				r.Header.Del("Range")
			}
			_, end, _ := strings.Cut(r.Header.Get("Range"), "-")

			mu.Lock()
			first := seen[r.URL.Path+end] == 0
			seen[r.URL.Path+end]++
			if first {
				n++
			}
			kind := n % 4
			mu.Unlock()

			if first {
				switch kind {
				case 0:
					http.Error(w, "busy", http.StatusServiceUnavailable)
					return
				case 1:
					w = &cutWriter{w, 300}
				case 2:
					w = &cutWriter{w, 0}
				case 3: // silence
					select {
					case <-r.Context().Done():
					case <-time.After(5 * time.Second):
					}
					return
				}
			}
			http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(data))
		}))
		t.Cleanup(srv.Close)
		return srv.URL
	}

	list := func(base string) (out []Segment) {
		for i := range split {
			out = append(out, Segment{URL: fmt.Sprintf("%s/%d.mp4", base, i)})
		}
		return out
	}

	for _, tc := range []struct {
		name string
		dl   Download
		want []byte
	}{
		{"plain", Download{URL: flaky(true)}, enc},
		{"plain without ranges", Download{URL: flaky(false)}, enc},
		{"decrypt", Download{URL: flaky(true), Keys: testKeys}, clear},
		{"decrypt without ranges", Download{URL: flaky(false), Keys: testKeys}, clear},
		{"list of parts", Download{Segments: list(flaky(false)), Keys: testKeys}, clear},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dl := tc.dl
			dl.Dest = filepath.Join(t.TempDir(), "out.mp4")
			dl.ChunkSize, dl.Concurrency = 300_000, 8
			if err := New().Do(&dl); err != nil {
				t.Fatal(err)
			}
			if got, _ := os.ReadFile(dl.Dest); !bytes.Equal(got, tc.want) {
				t.Errorf("wrong content: %d bytes, want %d", len(got), len(tc.want))
			}
			if dl.Size() != uint64(len(enc)) {
				t.Errorf("counted %d bytes, want %d", dl.Size(), len(enc))
			}
		})
	}
}

func TestRetry_GivesUp(t *testing.T) {
	for name, tc := range map[string]struct {
		code  int
		tries int64
	}{
		"server error": {http.StatusBadGateway, transferTries},
		"not found":    {http.StatusNotFound, 1},
	} {
		t.Run(name, func(t *testing.T) {
			var tries int64
			srv := contentServer(t, patterned(100_000), func(w http.ResponseWriter, r *http.Request) bool {
				if strings.HasSuffix(r.Header.Get("Range"), "-99999") {
					atomic.AddInt64(&tries, 1)
					http.Error(w, "no", tc.code)
					return false
				}
				return true
			})
			dir := t.TempDir()
			err := New().Do(&Download{URL: srv.URL, Dir: dir, ChunkSize: 10_000, Concurrency: 1})
			if err == nil || !strings.Contains(err.Error(), fmt.Sprint(tc.code)) {
				t.Errorf("want status %d in the error, got %v", tc.code, err)
			}
			if tries != tc.tries {
				t.Errorf("tried %d times, want %d", tries, tc.tries)
			}
			assertNoFiles(t, dir) // it would have the full size, and look complete
		})
	}
}

func TestIsTransient(t *testing.T) {
	_, diskErr := os.Create(filepath.Join(t.TempDir(), "no", "such", "dir"))
	for _, tc := range []struct {
		err  error
		want bool
	}{
		{io.ErrUnexpectedEOF, true},
		{errStalled, true},
		{fmt.Errorf("part 3: %w", &statusError{code: 429}), true},
		{&statusError{code: 403}, false},
		{diskErr, false},
	} {
		if got := isTransient(tc.err); got != tc.want {
			t.Errorf("%v: got %v", tc.err, got)
		}
	}
	if err := New().Download("invalid://x", "y"); err == nil || isTransient(err) {
		t.Errorf("invalid scheme: %v", err)
	}
}

func TestRetryAfter(t *testing.T) {
	for value, want := range map[string]time.Duration{"": 0, "7": 7 * time.Second, "86400": maxRetryAfter, "-1": 0, "soon": 0} {
		res := &http.Response{Header: http.Header{"Retry-After": {value}}}
		if got := newStatusError("", res).(*statusError).after; got != want {
			t.Errorf("%q: got %v, want %v", value, got, want)
		}
	}
}

// Chunks only get their own connection, and so their own speed, over HTTP/1.1.
func TestDefaultClient_NoHTTP2(t *testing.T) {
	var proto atomic.Value
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		proto.Store(r.Proto)
	}))
	srv.EnableHTTP2 = true
	srv.StartTLS()
	defer srv.Close()

	tr := DefaultClient.Transport.(*http.Transport).Clone()
	tr.TLSClientConfig = srv.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
	tr.TLSClientConfig.NextProtos = nil
	res, err := (&http.Client{Transport: tr}).Get(srv.URL)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if proto.Load() != "HTTP/1.1" {
		t.Errorf("got %v", proto.Load())
	}
}

func sidxBox(sizes ...int) []byte {
	b := make([]byte, 22)
	binary.BigEndian.PutUint32(b[4:], 1)
	binary.BigEndian.PutUint32(b[8:], 1000)
	b = binary.BigEndian.AppendUint16(b, uint16(len(sizes)))
	for _, n := range sizes {
		b = binary.BigEndian.AppendUint32(b, uint32(n))
		b = append(b, 0, 0, 7, 0xd0, 0x90, 0, 0, 0)
	}
	return box("sidx", b)
}

type request struct{ start, end int }

// logRequests serves data and records which ranges are asked for.
func logRequests(t *testing.T, data []byte) (url string, requests func() []request) {
	var mu sync.Mutex
	var log []request
	srv := contentServer(t, data, func(w http.ResponseWriter, r *http.Request) bool {
		q := request{0, len(data) - 1}
		fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-%d", &q.start, &q.end)
		mu.Lock()
		log = append(log, q)
		mu.Unlock()
		return true
	})
	return srv.URL, func() []request {
		mu.Lock()
		defer mu.Unlock()
		return log
	}
}

// Some packagers put an index in front of each segment. The first one says
// nothing about the rest of the file, which used to end up in a single request.
func TestIndexForEachSegment(t *testing.T) {
	useFakeFlux(t, "ok")
	enc, clear := fragmentedFile(20, 100_000, false)
	split, splitClear := splitFile(enc, 20), splitFile(clear, 20)
	data, want := split[0], splitClear[0]
	for i := 1; i < len(split); i++ {
		idx := sidxBox(len(split[i]))
		data = append(append(append([]byte{}, data...), idx...), split[i]...)
		want = append(append(append([]byte{}, want...), idx...), splitClear[i]...)
	}

	const chunk = 200_000
	for name, keys := range map[string][]*RawKeys{"plain": nil, "decrypt": testKeys} {
		t.Run(name, func(t *testing.T) {
			url, requests := logRequests(t, data)
			dest := filepath.Join(t.TempDir(), "out.mp4")
			if err := New().Do(&Download{URL: url, Dest: dest, ChunkSize: chunk, Concurrency: 4, Keys: keys}); err != nil {
				t.Fatal(err)
			}
			wantFile := data
			if keys != nil {
				wantFile = want
			}
			if got, _ := os.ReadFile(dest); !bytes.Equal(got, wantFile) {
				t.Error("wrong content")
			}
			for _, r := range requests() {
				if r.end-r.start+1 > chunk {
					t.Errorf("a request for %d bytes", r.end-r.start+1)
				}
			}
		})
	}

	t.Run("parts", func(t *testing.T) {
		url, _ := logRequests(t, data)
		_, files, err := doParts(t, &Download{URL: url, Dest: filepath.Join(t.TempDir(), "out.mp4"), ChunkSize: chunk, Concurrency: 4})
		if err != nil {
			t.Fatal(err)
		}
		var joined []byte
		for _, f := range files {
			b, _ := os.ReadFile(f)
			if len(b) > chunk {
				t.Errorf("%s has %d bytes", f, len(b))
			}
			joined = append(joined, b...)
		}
		if !bytes.Equal(joined, data) {
			t.Error("joined parts differ from the source")
		}
	})
}

func TestGetInfo_FindsIndex(t *testing.T) {
	media := patterned(6_000_000)
	segments := []int{1_000_000, 2_000_000, 3_000_000}
	for name, tc := range map[string]struct {
		head     []byte // all before the index
		index    []byte
		requests int
	}{
		"near the start":       {box("ftyp", make([]byte, 8)), sidxBox(segments...), 1},
		"behind a large box":   {append(box("ftyp"), box("moov", make([]byte, 5_000_000))...), sidxBox(segments...), 2},
		"across the first end": {box("moov", make([]byte, probeSize-28)), sidxBox(segments...), 2},
		"none":                 {append(box("ftyp"), box("moov", make([]byte, 5_000_000))...), nil, 2},
		"not an mp4":           {[]byte("GIF89a, or something else"), nil, 1},
	} {
		t.Run(name, func(t *testing.T) {
			front := append(append([]byte{}, tc.head...), tc.index...)
			url, requests := logRequests(t, append(front, box("mdat", media)...))

			info, err := NewDownload(context.Background(), url, "").GetInfo()
			if err != nil {
				t.Fatal(err)
			}
			if tc.index == nil {
				if len(info.SidxAll) != 0 {
					t.Errorf("found an index: %+v", info.SidxAll[0])
				}
			} else if len(info.SidxAll) != 1 {
				t.Errorf("found %d indexes", len(info.SidxAll))
			} else {
				at := int64(len(front))
				got := info.SidxAll[0]
				want := SidxRanges{Range{0, at - 1}, []Range{{at, at + 999_999}, {at + 1_000_000, at + 2_999_999}, {at + 3_000_000, at + 5_999_999}}}
				if fmt.Sprint(*got) != fmt.Sprint(want) {
					t.Errorf("got %v, want %v", *got, want)
				}
			}
			total := 0
			for _, r := range requests() {
				total += r.end - r.start + 1
			}
			if len(requests()) != tc.requests || total > 3*probeSize {
				t.Errorf("%d requests for %d bytes: %v", len(requests()), total, requests())
			}
		})
	}
}

// Ranges that follow each other are requested together.
func TestJoin_MergesByteRanges(t *testing.T) {
	useFakeFlux(t, "ok")
	enc, clear := fragmentedFile(200, 5000, false)
	url, requests := logRequests(t, enc)

	var list []Segment
	at := int64(0)
	for _, p := range splitFile(enc, 200) {
		list = append(list, Segment{URL: url, Range: &Range{at, at + int64(len(p)) - 1}})
		at += int64(len(p))
	}
	dl := &Download{Segments: list, Dest: filepath.Join(t.TempDir(), "out.mp4"), Keys: testKeys, ChunkSize: 100_000}
	if err := New().Do(dl); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dl.Dest); !bytes.Equal(got, clear) {
		t.Error("output differs from the clear file")
	}
	if n := len(requests()); n < 10 || n > 12 {
		t.Errorf("%d requests", n)
	}
	if dl.TotalSize() != uint64(len(enc)) {
		t.Errorf("total size: got %d, want %d", dl.TotalSize(), len(enc))
	}
}

func TestProgress_StopsWithDownload(t *testing.T) {
	data := patterned(100_000)
	srv := contentServer(t, data, nil)
	var last uint64 // not atomic: the race detector checks that calls have ended
	g := New()
	g.ProgressFunc = func(d *Download) { last = d.Size() }
	for i := 0; i < 20; i++ {
		last = 0
		if err := g.Do(&Download{URL: srv.URL, Dir: t.TempDir(), Interval: 1}); err != nil {
			t.Fatal(err)
		}
		if last != uint64(len(data)) {
			t.Fatalf("the last update says %d of %d bytes", last, len(data))
		}
	}
}

func TestCancel_LeavesNoFile(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	srv := contentServer(t, patterned(100_000), func(w http.ResponseWriter, r *http.Request) bool {
		if strings.HasPrefix(r.Header.Get("Range"), "bytes=50000-") {
			cancel()
			<-r.Context().Done()
			return false
		}
		return true
	})
	dir := t.TempDir()
	if err := NewWithContext(ctx).Do(&Download{URL: srv.URL, Dir: dir, ChunkSize: 10_000}); !errors.Is(err, context.Canceled) {
		t.Errorf("got %v", err)
	}
	assertNoFiles(t, dir)
}
