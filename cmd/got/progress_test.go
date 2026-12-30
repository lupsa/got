package main

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"testing"
	"time"
)

var ansiCode = regexp.MustCompile("\x1b\\[[0-9;]*[a-zA-Z]")

func shown(s string) string { return ansiCode.ReplaceAllString(s, "") }

var (
	plain    = state{name: "video.mp4", size: 45e6, total: 100e6, exact: true, speed: 5e6}
	withKey  = state{name: "video.mp4", size: 45e6, total: 100e6, exact: true, speed: 5e6, decrypt: true, decrypted: 21e6, partsDone: 3, parts: 10}
	decrypts = state{name: "video.mp4", size: 100e6, total: 100e6, exact: true, speed: 50e6, decrypt: true, decrypted: 60e6, partsDone: 10, parts: 10}
	list     = state{name: "video.mp4", size: 20e6, total: 80e6, speed: 5e6, partsDone: 1, parts: 10}
	noSizes  = state{name: "video.mp4", size: 20e6, speed: 5e6, partsDone: 4, parts: 10}
	unknown  = state{name: "video.mp4", size: 20e6, speed: 5e6}
)

func TestLine_Content(t *testing.T) {
	for _, tc := range []struct {
		name  string
		state state
		n     int
		total int
		want  string // without a terminal, so without a bar
	}{
		{"plain", plain, 1, 1, "45.0%  45 MB/100 MB  5.0 MB/s  ETA 0:11"},
		{"batch", plain, 2, 5, "[2/5] video.mp4 45.0%  45 MB/100 MB  5.0 MB/s  ETA 0:11"},
		{"batch from a pipe", plain, 2, 0, "[2] video.mp4 45.0%  45 MB/100 MB  5.0 MB/s  ETA 0:11"},
		{"with a key", withKey, 1, 1, "45.0%  45 MB/100 MB  5.0 MB/s  ETA 0:11  decrypted 21%"},
		{"only decryption left", decrypts, 1, 1, "decrypting 60.0%  60 MB/100 MB   50 MB/s  ETA 0:01"},
		{"estimated size", list, 1, 1, "25.0%  20 MB/~80 MB  5.0 MB/s  ETA 0:12"},
		{"parts of unknown size", noSizes, 1, 1, "40.0%  20 MB, part 4 of 10  5.0 MB/s"},
		{"unknown size", unknown, 1, 1, "20 MB  5.0 MB/s"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newBatch(&screen{})
			b.n, b.total = tc.n, tc.total
			if got := b.line(0, tc.state); got != tc.want {
				t.Errorf("got  %q\nwant %q", got, tc.want)
			}
		})
	}
}

// A line that is too long wraps, and then each update adds one.
func TestLine_Fits(t *testing.T) {
	long := withKey
	long.name = strings.Repeat("字幕🎬", 20) + "e01.mp4"
	big := state{name: "x.mp4", size: 999e9, total: 9999e9, exact: true, speed: 123e6, decrypt: true, decrypted: 998e9, parts: 9, partsDone: 1}
	for i, s := range []state{plain, withKey, decrypts, list, noSizes, unknown, long, big} {
		for _, total := range []int{1, 0, 1000} {
			for width := 1; width <= 300; width++ {
				b := newBatch(&screen{})
				b.n, b.total = 999, total
				if got := columns(shown(b.line(width, s))); got > max(width-1, 0) {
					t.Fatalf("state %d: %d columns in a terminal of %d: %q", i, got, width, b.line(width, s))
				}
			}
		}
	}
}

func TestLine_HasBar(t *testing.T) {
	for _, tc := range []struct {
		width, total int
		state        state
		want         bool
	}{{80, 1, plain, true}, {80, 1, withKey, true}, {80, 99, plain, true}, {80, 99, withKey, true}, {80, 99, decrypts, true}, {80, 1, unknown, false}, {40, 1, plain, false}} {
		b := newBatch(&screen{})
		b.n, b.total = 10, tc.total
		if got := b.line(tc.width, tc.state); strings.Contains(shown(got), r) != tc.want {
			t.Errorf("width %d, %d files: %q", tc.width, tc.total, got)
		}
	}
}

func TestLine_NeverGoesBack(t *testing.T) {
	b := newBatch(&screen{})
	b.n, b.total = 1, 1
	percentage := func(s state) string { return strings.Fields(b.line(0, s))[0] }

	s := list
	if got := percentage(s); got != "25.0%" {
		t.Error(got)
	}
	s.total = 160e6 // the other parts turn out to be larger
	if got := percentage(s); got != "25.0%" {
		t.Error(got)
	}
	s.size = 160e6 // it can't be complete, as parts are missing
	if got := percentage(s); got != "99.0%" {
		t.Error(got)
	}
	// Decryption is counted from the start.
	s.partsDone, s.exact, s.decrypt, s.decrypted = s.parts, true, true, 16e6
	if got := b.line(0, s); !strings.HasPrefix(got, "decrypting 10.0%") {
		t.Error(got)
	}
}

func TestFit(t *testing.T) {
	for _, tc := range []struct {
		s     string
		width int
		want  string
	}{{"video.mp4", 9, "video.mp4"}, {"series-s01e01.mp4", 10, "...e01.mp4"}, {"字幕字幕", 7, "...字幕"}, {"abcdef", 2, ".."}, {"abc", 0, ""}, {"abc", -5, ""}} {
		if got := fit(tc.s, tc.width); got != tc.want {
			t.Errorf("%q in %d: got %q, want %q", tc.s, tc.width, got, tc.want)
		}
	}
}

func TestParseProxy(t *testing.T) {
	for in, want := range map[string]string{
		"localhost:8080":           "http://localhost:8080",
		"http://u:p@1.2.3.4:80":    "http://u:p@1.2.3.4:80",
		"socks5://127.0.0.1:1080":  "socks5://127.0.0.1:1080",
		"ftp://x":                  "",
		"http://":                  "",
		"http://u:secret@host:bad": "",
	} {
		u, err := parseProxy(in)
		if (err == nil) != (want != "") || err == nil && u.String() != want {
			t.Errorf("%s: got %v, %v", in, u, err)
		}
		if err != nil && strings.Contains(err.Error(), "secret") {
			t.Errorf("the password is in %v", err)
		}
	}
}

func TestFormats(t *testing.T) {
	for _, tc := range []struct{ got, want string }{
		{clock(5 * time.Second), "0:05"},
		{clock(83 * time.Second), "1:23"},
		{clock(time.Hour + 2*time.Minute + 3*time.Second), "1:02:03"},
		{duration(2345 * time.Millisecond), "2.3s"},
		{duration(83400 * time.Millisecond), "1m23s"},
		{urlName("https://example.com/a/video.mp4?token=1"), "video.mp4"},
		{urlName("https://example.com/"), "example.com"},
		{printable("a\x1b[2Jb\rc\n"), "a[2Jbc"},
		{withURL("https://e.com/x", errors.New("no")).Error(), "https://e.com/x: no"},
		{withURL("https://e.com/x", fmt.Errorf("y: %w", &url.Error{Op: "Get", URL: "u", Err: errors.New("no")})).Error(), `y: Get "u": no`},
	} {
		if tc.got != tc.want {
			t.Errorf("got %q, want %q", tc.got, tc.want)
		}
	}
}
