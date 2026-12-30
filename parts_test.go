//go:build !windows

package got

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// fakePackager installs a shell script in place of Shaka Packager. The script
// sees the FIFO as $in, the output path as $out and the stream name as $stream.
// Use exec for a command that may be killed, so that it leaves no orphan behind.
func fakePackager(t *testing.T, body string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "packager")
	script := `#!/bin/sh
field() { echo "$spec" | tr ',' '\n' | sed -n "s/^$1=//p"; }
spec=$1
in=$(field in); out=$(field output); stream=$(field stream)
` + body + "\n"
	if err := os.WriteFile(path, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SHAKA_PACKAGER", path)
}

func contentServer(t *testing.T, data []byte) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(data))
	}))
	t.Cleanup(srv.Close)
	return srv
}

func patterned(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 7 >> 3)
	}
	return b
}

var testKeys = []*RawKeys{{Kid: strings.Repeat("a", 32), Key: strings.Repeat("b", 32)}}

// doParts runs DoParts and fails the test if it hangs.
func doParts(t *testing.T, d *Download) (string, []string, error) {
	t.Helper()
	type result struct {
		out   string
		files []string
		err   error
	}
	c := make(chan result, 1)
	go func() {
		out, files, err := New().DoParts(d)
		c <- result{out, files, err}
	}()
	select {
	case r := <-c:
		return r.out, r.files, r.err
	case <-time.After(20 * time.Second):
		t.Fatal("DoParts did not return")
		return "", nil, nil
	}
}

func assertNoTempDir(t *testing.T, dest string) {
	t.Helper()
	if _, err := os.Stat(dest + ".parts.tmp"); !os.IsNotExist(err) {
		t.Errorf("temp dir was left behind (err=%v)", err)
	}
}

func TestParts_WithoutKeysKeepsParts(t *testing.T) {
	t.Setenv("SHAKA_PACKAGER", "/does/not/exist") // must not be needed
	data := patterned(100_000)
	srv := contentServer(t, data)
	dest := filepath.Join(t.TempDir(), "out.mp4")

	out, files, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: 7000, Concurrency: 4})
	if err != nil {
		t.Fatal(err)
	}
	if out != dest+".parts" {
		t.Errorf("parts dir: got %q", out)
	}
	var joined []byte
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		joined = append(joined, b...)
	}
	if !bytes.Equal(joined, data) {
		t.Error("joined parts differ from the source")
	}
	assertNoTempDir(t, dest)
}

func TestParts_WithKeysFeedsPackagerInOrder(t *testing.T) {
	fakePackager(t, `exec cat "$in" > "$out"`)
	data := patterned(500_000)
	srv := contentServer(t, data)
	dest := filepath.Join(t.TempDir(), "out.mp4")

	if _, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: 3000, Concurrency: 16, Keys: testKeys}); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Error("packager did not receive the file in order")
	}
	assertNoTempDir(t, dest)
}

// Parts finishing while another one fails used to close a channel twice and panic.
func TestParts_FailingPartReturnsError(t *testing.T) {
	fakePackager(t, `exec cat "$in" > "$out"`)
	data := patterned(200_000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("Range"), "bytes=50000-") {
			http.Error(w, "nope", http.StatusInternalServerError)
			return
		}
		http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()

	for i := 0; i < 30; i++ {
		dest := filepath.Join(t.TempDir(), "out.mp4")
		_, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: 1000, Concurrency: 32, Keys: testKeys})
		if err == nil || !strings.Contains(err.Error(), "got 500") {
			t.Fatalf("want the HTTP error, got %v", err)
		}
		assertNoTempDir(t, dest)
	}
}

// The packager quits without ever opening the FIFO, e.g. on a malformed key.
func TestParts_PackagerExitStopsDownload(t *testing.T) {
	fakePackager(t, `exit 3`)
	data := patterned(100_000)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rng := r.Header.Get("Range")
		if rng != "bytes=0-0" && rng != "bytes=0-99999" { // let the probes through
			select {
			case <-time.After(time.Second):
			case <-r.Context().Done():
				return
			}
		}
		http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "out.mp4")
	start := time.Now()
	// 100 parts, 2 at a time, 1s each: 50s if the download isn't stopped.
	_, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: 1000, Concurrency: 2, Keys: testKeys})
	if err == nil || !strings.Contains(err.Error(), "packager failed: exit status 3") {
		t.Fatalf("want the packager error, got %v", err)
	}
	if took := time.Since(start); took > 5*time.Second {
		t.Errorf("error took %s to surface", took)
	}
	assertNoTempDir(t, dest)
}

// The packager quits halfway through reading.
func TestParts_PackagerExitMidStream(t *testing.T) {
	fakePackager(t, `head -c 10 "$in" > /dev/null; exit 4`)
	srv := contentServer(t, patterned(2_000_000))
	dest := filepath.Join(t.TempDir(), "out.mp4")

	_, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: 200_000, Concurrency: 2, Keys: testKeys})
	if err == nil || !strings.Contains(err.Error(), "packager failed: exit status 4") {
		t.Fatalf("want the packager error, got %v", err)
	}
	assertNoTempDir(t, dest)
}

func TestParts_CancelledContext(t *testing.T) {
	fakePackager(t, `exec cat "$in" > "$out"`)
	data := patterned(100_000)
	ctx, cancel := context.WithCancel(context.Background())
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.Header.Get("Range"), "bytes=50000-") {
			cancel()
			<-r.Context().Done()
			return
		}
		http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(data))
	}))
	defer srv.Close()

	dest := filepath.Join(t.TempDir(), "out.mp4")
	_, _, err := doParts(t, &Download{ctx: ctx, URL: srv.URL, Dest: dest, ChunkSize: 1000, Concurrency: 4, Keys: testKeys})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("want context.Canceled, got %v", err)
	}
	assertNoTempDir(t, dest)
}

func box(typ string, payload ...[]byte) []byte {
	body := bytes.Join(payload, nil)
	n := len(body) + 8
	return append([]byte{byte(n >> 24), byte(n >> 16), byte(n >> 8), byte(n), typ[0], typ[1], typ[2], typ[3]}, body...)
}

func track(handler string) []byte {
	hdlr := append(make([]byte, 8), handler...)
	hdlr = append(hdlr, make([]byte, 13)...) // reserved + empty name
	return box("trak", box("mdia", box("hdlr", hdlr)))
}

func TestParts_SelectsStreamByTrackType(t *testing.T) {
	fakePackager(t, `cat "$in" > /dev/null; printf %s "$stream" > "$out"`)
	ftyp := box("ftyp", []byte("isom\x00\x00\x00\x00isom"))

	for _, tc := range []struct {
		name, want string
		file       []byte
	}{
		{"audio only", "audio", append(ftyp[:len(ftyp):len(ftyp)], box("moov", track("soun"))...)},
		{"video only", "video", append(ftyp[:len(ftyp):len(ftyp)], box("moov", track("vide"))...)},
		{"audio then video", "video", append(ftyp[:len(ftyp):len(ftyp)], box("moov", track("soun"), track("vide"))...)},
		{"unknown", "video", patterned(1000)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := contentServer(t, tc.file)
			dest := filepath.Join(t.TempDir(), "out.mp4")
			if _, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, Keys: testKeys}); err != nil {
				t.Fatal(err)
			}
			got, _ := os.ReadFile(dest)
			if string(got) != tc.want {
				t.Errorf("stream: got %q want %q", got, tc.want)
			}
		})
	}
}
