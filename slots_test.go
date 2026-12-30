package got

import (
	"bufio"
	"context"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// A server that refuses requests above some number gets fewer of them, and the
// download works.
func TestSlots_TooManyRequests(t *testing.T) {
	data := patterned(2_000_000)
	for name, refuse := range map[string]func(w http.ResponseWriter){
		"429":   func(w http.ResponseWriter) { http.Error(w, "too many", http.StatusTooManyRequests) },
		"503":   func(w http.ResponseWriter) { http.Error(w, "busy", http.StatusServiceUnavailable) },
		"reset": func(w http.ResponseWriter) { panic(http.ErrAbortHandler) },
	} {
		for _, concurrency := range []uint{32, 0} {
			t.Run(name, func(t *testing.T) {
				var active, refused, served int64
				srv := contentServer(t, data, func(w http.ResponseWriter, r *http.Request) bool {
					defer atomic.AddInt64(&active, -1)
					if atomic.AddInt64(&active, 1) > 4 {
						atomic.AddInt64(&refused, 1)
						refuse(w)
						return false
					}
					atomic.AddInt64(&served, 1)
					time.Sleep(2 * time.Millisecond)
					return true
				})
				dl := &Download{URL: srv.URL, Dest: filepath.Join(t.TempDir(), "x"), ChunkSize: 10_000, Concurrency: concurrency}
				if err := New().Do(dl); err != nil {
					t.Fatal(err)
				}
				if got, _ := os.ReadFile(dl.Dest); string(got) != string(data) {
					t.Error("wrong content")
				}
				// If a connection is cut, net/http tries again by itself, any number of times.
				if refused == 0 || refused > served && name != "reset" {
					t.Errorf("%d requests were refused, %d served", refused, served)
				}
			})
		}
	}
}

func TestSlots(t *testing.T) {
	ctx := context.Background()
	s := newSlots(8, 8)
	for i := 0; i < 8; i++ {
		s.acquire(ctx, false)
	}
	for i := 0; i < 5; i++ {
		if !s.refused() {
			t.Fatal("not taken for a refusal")
		}
	}
	if s.limit != 3 {
		t.Errorf("5 of 8 were refused, and the limit is %d", s.limit)
	}

	// Those that were refused go first.
	order := make(chan string, 2)
	go func() { s.acquire(ctx, false); order <- "new" }()
	time.Sleep(20 * time.Millisecond)
	go func() { s.acquire(ctx, true); order <- "again" }()
	time.Sleep(20 * time.Millisecond)
	s.release(false)
	if got := <-order; got != "again" {
		t.Errorf("%s was first", got)
	}
	s.release(false)
	<-order

	// Successes make room for one more, but not for more than there were.
	for i := 0; i < 1000; i++ {
		s.release(true)
		s.acquire(ctx, false)
	}
	if s.limit != 8 {
		t.Errorf("the limit is %d after many successes", s.limit)
	}

	// The last one can't blame others.
	for s.used > 1 {
		s.release(false)
	}
	if s.refused() {
		t.Error("the only request gave up its slot")
	}

	ended, cancel := context.WithCancel(ctx)
	cancel()
	used := s.used
	if err := s.acquire(ended, false); err == nil || s.used != used+1 {
		t.Errorf("got %v, %d used", err, s.used)
	}
}

// The network gives each connection the same speed, up to a total.
func TestTune(t *testing.T) {
	for name, tc := range map[string]struct{ start, max, total, want int }{
		"more is faster":          {8, 64, 1000, 64},
		"up to the maximum":       {8, 20, 1000, 20},
		"no more than 8 count":    {8, 64, 8, 8},
		"20 count":                {8, 64, 20, 32}, // 16 are slower than that
		"too many to start with":  {24, 64, 5, 24},
		"nobody waits for a slot": {8, 64, 0, 8},
	} {
		t.Run(name, func(t *testing.T) {
			s := newSlots(tc.start, tc.max)
			if tc.total > 0 {
				s.waiting = 1000
			}
			s.tune(func() (float64, bool) { return float64(min(s.limit, tc.total)), true })
			if s.limit != tc.want {
				t.Errorf("ended with %d connections, want %d", s.limit, tc.want)
			}
		})
	}

	t.Run("not after a refusal", func(t *testing.T) {
		s := newSlots(8, 64)
		s.waiting, s.used = 1000, 8
		s.refused()
		s.tune(func() (float64, bool) { return float64(s.limit), true })
		if s.limit != 7 {
			t.Errorf("ended with %d connections", s.limit)
		}
	})

	t.Run("until the download ends", func(t *testing.T) {
		s := newSlots(8, 64)
		s.waiting = 1000
		n := 0
		s.tune(func() (float64, bool) { n++; return float64(s.limit), n < 3 })
		if s.limit != 32 {
			t.Errorf("ended with %d connections", s.limit)
		}
	})
}

func TestMeasureSpeed(t *testing.T) {
	defer func(a, b time.Duration) { tuneSettle, tuneWindow = a, b }(tuneSettle, tuneWindow)
	tuneSettle, tuneWindow = 0, 50*time.Millisecond
	d := &Download{}
	time.AfterFunc(10*time.Millisecond, func() { d.addProgress(1000) })
	if got, ok := d.measureSpeed(context.Background()); !ok || got > 20_000 {
		t.Errorf("1000 bytes in 50 ms are not %v per second, %v", got, ok)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	tuneWindow = time.Hour
	if _, ok := d.measureSpeed(ctx); ok {
		t.Error("it goes on after the end")
	}
}

// proxyServer is a CONNECT proxy that leads to addr. answer may turn down requests.
func proxyServer(t *testing.T, addr string, answer func(r *http.Request) int) string {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if code := answer(r); code != http.StatusOK {
			w.WriteHeader(code)
			return
		}
		up, err := net.Dial("tcp", addr)
		if err != nil {
			return
		}
		defer up.Close()
		w.WriteHeader(http.StatusOK)
		c, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			return
		}
		defer c.Close()
		go io.Copy(up, bufio.NewReader(buf))
		io.Copy(c, up)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

func TestProxy(t *testing.T) {
	data := patterned(500_000)
	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "x", time.Time{}, strings.NewReader(string(data)))
	}))
	origin.Config.ErrorLog = log.New(io.Discard, "", 0) // connections that end early
	origin.StartTLS()
	defer origin.Close()
	addr := origin.Listener.Addr().String()

	client := func(proxy string) *http.Client {
		u, _ := url.Parse(proxy)
		tr := DefaultClient.Transport.(*http.Transport).Clone()
		tr.Proxy = http.ProxyURL(u)
		tr.TLSClientConfig = origin.Client().Transport.(*http.Transport).TLSClientConfig.Clone()
		tr.TLSClientConfig.NextProtos = nil
		return &http.Client{Transport: tr}
	}

	t.Run("refuses some connections", func(t *testing.T) {
		var n int64
		proxy := proxyServer(t, addr, func(*http.Request) int {
			if n := atomic.AddInt64(&n, 1); n > 3 && n%2 == 0 {
				return http.StatusTooManyRequests
			}
			return http.StatusOK
		})
		dl := &Download{URL: "https://" + addr, Dest: filepath.Join(t.TempDir(), "x"), ChunkSize: 5000, Concurrency: 16, Client: client(proxy)}
		if err := New().Do(dl); err != nil {
			t.Fatal(err)
		}
		if got, _ := os.ReadFile(dl.Dest); string(got) != string(data) {
			t.Error("wrong content")
		}
	})

	for code, want := range map[int]string{407: "the proxy wants another user name or password: 407", 403: "the proxy refused the connection: 403"} {
		t.Run(want, func(t *testing.T) {
			var n int64
			proxy := proxyServer(t, addr, func(*http.Request) int { atomic.AddInt64(&n, 1); return code })
			err := New().Do(&Download{URL: "https://" + addr, Dir: t.TempDir(), Client: client(proxy)})
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Errorf("got %v", err)
			}
			if n != 1 {
				t.Errorf("tried %d times", n)
			}
		})
	}
}
