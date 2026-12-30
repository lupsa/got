package got

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// The test binary doubles as a fake "flux --daemon", so the tests don't need the
// real one. Its cipher is to invert the bytes inside each mdat.
func init() {
	if mode := os.Getenv("GOT_FAKE_FLUX"); mode != "" {
		fakeFluxMain(mode)
		os.Exit(0)
	}
	retryDelay = time.Millisecond
	minDecryptBatch = 1 << 20
}

func fakeFluxMain(mode string) {
	if mode == "crash" {
		fmt.Fprintln(os.Stderr, "fake flux: boom")
		os.Exit(3)
	}
	in := bufio.NewScanner(os.Stdin)
	for in.Scan() {
		var job fluxJob
		err := json.Unmarshal(in.Bytes(), &job)
		if path := os.Getenv("GOT_FAKE_FLUX_LOG"); path != "" {
			f, _ := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
			switch {
			case job.SkipKeyCheck:
				fmt.Fprintln(f, "none")
			case job.FFmpegPath != "":
				fmt.Fprintln(f, "quick")
			default:
				fmt.Fprintln(f, "full")
			}
			f.Close()
		}
		if err == nil && mode == "reject" {
			err = errors.New("wrong key")
		}
		if err == nil {
			err = fakeDecrypt(job)
		}
		res := map[string]any{"ok": err == nil}
		if err != nil {
			res["error"] = err.Error()
		}
		b, _ := json.Marshal(res)
		fmt.Println(string(b))
	}
}

func fakeDecrypt(job fluxJob) error {
	if len(job.Keys) != 1 || job.Keys[0] != testKeys[0].Kid+":"+testKeys[0].Key {
		return fmt.Errorf("got keys %v", job.Keys)
	}
	b, err := os.ReadFile(job.Input)
	if err != nil {
		return err
	}
	if !job.InPlace {
		return os.WriteFile(job.Output, append([]byte("whole:"), b...), 0644)
	}
	if bytes.Index(b, []byte("moof")) > 64<<20 {
		return errors.New("init section is too large") // like the real one
	}
	if bytes.Contains(b, []byte("senc")) {
		if err := fakeDecryptSamples(b, !job.SkipKeyCheck); err != nil {
			return err
		}
		return os.WriteFile(job.Input, b, 0644)
	}
	for at := 0; at < len(b); {
		size := int(binary.BigEndian.Uint32(b[at:]))
		body := b[at+8 : at+size]
		switch string(b[at+4 : at+8]) {
		case "moof":
			// Made by fragmentedFile(abs=true): the fragment carries its own offset.
			if tfhd := body[16:]; tfhd[3] == 1 {
				if want := int(binary.BigEndian.Uint64(tfhd[8:])); want != at {
					return fmt.Errorf("fragment is at %d, but says %d", at, want)
				}
			}
		case "mdat":
			invert(body)
			if bytes.Contains(body, []byte("POISON")) {
				return errors.New("bad batch")
			}
		}
		at += size
	}
	return os.WriteFile(job.Input, b, 0644)
}

func invert(b []byte) {
	for i := range b {
		b[i] ^= 0xFF
	}
}

func useFakeFlux(t *testing.T, mode string) {
	t.Helper()
	exe, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("FLUX_PATH", exe)
	t.Setenv("GOT_FAKE_FLUX", mode)
}

var testKeys = []*RawKeys{{Kid: strings.Repeat("a", 32), Key: strings.Repeat("b", 32)}}

func box(typ string, payload ...[]byte) []byte {
	body := bytes.Join(payload, nil)
	b := binary.BigEndian.AppendUint32(nil, uint32(len(body)+8))
	return append(append(b, typ...), body...)
}

func patterned(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte(i * 7 >> 3)
	}
	return b
}

// fragmentedFile returns an "encrypted" fragmented MP4 and its clear version.
func fragmentedFile(fragments, size int, abs bool) (enc, clear []byte) {
	enc = append(box("ftyp", []byte("isom\x00\x00\x00\x00")), box("moov", patterned(500))...)
	clear = append([]byte(nil), enc...)
	for i := 0; i < fragments; i++ {
		tfhd := []byte{0, 0, 0, 0, 0, 0, 0, 1}
		if abs {
			tfhd[3] = 1
			tfhd = binary.BigEndian.AppendUint64(tfhd, uint64(len(enc)))
		}
		moof := box("moof", box("traf", box("tfhd", tfhd)))
		data := patterned(size + i)
		clear = append(append(clear, moof...), box("mdat", data)...)
		invert(data)
		enc = append(append(enc, moof...), box("mdat", data)...)
	}
	tail := box("mfra", patterned(40))
	return append(enc, tail...), append(clear, tail...)
}

func contentServer(t *testing.T, data []byte, before func(w http.ResponseWriter, r *http.Request) bool) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if before == nil || before(w, r) {
			http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(data))
		}
	}))
	t.Cleanup(srv.Close)
	return srv
}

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
	case <-time.After(30 * time.Second):
		t.Fatal("DoParts did not return")
		return "", nil, nil
	}
}

func assertNoFiles(t *testing.T, dir string) {
	t.Helper()
	if e, _ := os.ReadDir(dir); len(e) != 0 {
		t.Errorf("files were left behind: %v", e)
	}
}

func TestParts_WithoutKeysKeepsParts(t *testing.T) {
	t.Setenv("FLUX_PATH", "/does/not/exist") // must not be needed
	data := patterned(100_000)
	srv := contentServer(t, data, nil)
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
}

func TestDecrypt_Fragmented(t *testing.T) {
	useFakeFlux(t, "ok")
	for _, tc := range []struct {
		name            string
		fragments, size int
		abs             bool
		chunk           uint64
	}{
		{"small fragments", 200, 900, false, 3001},
		{"several batches", 6, 700_000, false, 100_003},
		{"absolute offsets", 6, 700_000, true, 100_003},
		{"absolute offsets, large", 4, 25_000_000, true, 5_000_000},
		{"one chunk", 3, 5000, false, 1 << 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			enc, clear := fragmentedFile(tc.fragments, tc.size, tc.abs)
			srv := contentServer(t, enc, nil)
			dir := t.TempDir()
			dest := filepath.Join(dir, "out.mp4")

			if _, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: tc.chunk, Concurrency: 8, Keys: testKeys}); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(dest)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, clear) {
				t.Error("output differs from the clear file")
			}
			if e, _ := os.ReadDir(dir); len(e) != 1 {
				t.Errorf("temp files were left behind: %v", e)
			}
		})
	}
}

// The last chunk is held back until decrypted data has been written.
func TestDecrypt_HappensWhileDownloading(t *testing.T) {
	useFakeFlux(t, "ok")
	enc, clear := fragmentedFile(6, 1_100_000, false)
	const chunk = 100_000
	lastChunk := fmt.Sprintf("bytes=%d-", (len(enc)-1)/chunk*chunk)
	dest := filepath.Join(t.TempDir(), "out.mp4")

	srv := contentServer(t, enc, func(w http.ResponseWriter, r *http.Request) bool {
		if !strings.HasPrefix(r.Header.Get("Range"), lastChunk) {
			return true
		}
		for deadline := time.Now().Add(10 * time.Second); time.Now().Before(deadline); time.Sleep(5 * time.Millisecond) {
			if st, err := os.Stat(filepath.Join(dest+".parts.tmp", "decrypted.mp4")); err == nil && st.Size() > 5_000_000 {
				return true
			}
		}
		http.Error(w, "nothing decrypted yet", http.StatusInternalServerError)
		return false
	})

	if _, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: chunk, Concurrency: 4, Keys: testKeys}); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(dest); !bytes.Equal(got, clear) {
		t.Error("output differs from the clear file")
	}
}

func TestDecrypt_OtherFilesAreDecryptedWhole(t *testing.T) {
	useFakeFlux(t, "ok")
	for name, data := range map[string][]byte{
		"plain mp4":     append(append(box("ftyp", []byte("isom")), box("mdat", patterned(5000))...), box("moov", patterned(300))...),
		"not an mp4":    patterned(5000),
		"shorter box":   []byte("abc"),
		"no media data": box("ftyp", []byte("isom")),
	} {
		t.Run(name, func(t *testing.T) {
			srv := contentServer(t, data, nil)
			dest := filepath.Join(t.TempDir(), "out.mp4")
			if _, _, err := doParts(t, &Download{URL: srv.URL, Dest: dest, ChunkSize: 1000, Concurrency: 4, Keys: testKeys}); err != nil {
				t.Fatal(err)
			}
			got, _ := os.ReadFile(dest)
			if want := append([]byte("whole:"), data...); !bytes.Equal(got, want) {
				t.Errorf("flux got a different file: %d bytes, want %d", len(got), len(want))
			}
		})
	}
}

func TestDecrypt_Errors(t *testing.T) {
	enc, _ := fragmentedFile(200, 1000, false)

	t.Run("failing part", func(t *testing.T) {
		useFakeFlux(t, "ok")
		srv := contentServer(t, enc, func(w http.ResponseWriter, r *http.Request) bool {
			if strings.HasPrefix(r.Header.Get("Range"), "bytes=50000-") {
				http.Error(w, "nope", http.StatusInternalServerError)
				return false
			}
			return true
		})
		for i := 0; i < 20; i++ {
			dir := t.TempDir()
			_, _, err := doParts(t, &Download{URL: srv.URL, Dest: filepath.Join(dir, "out.mp4"), ChunkSize: 1000, Concurrency: 32, Keys: testKeys})
			if err == nil || !strings.Contains(err.Error(), "got 500") {
				t.Fatalf("want the HTTP error, got %v", err)
			}
			assertNoFiles(t, dir)
		}
	})

	t.Run("truncated file", func(t *testing.T) {
		useFakeFlux(t, "ok")
		srv := contentServer(t, enc[:len(enc)-500], nil)
		dir := t.TempDir()
		_, _, err := doParts(t, &Download{URL: srv.URL, Dest: filepath.Join(dir, "out.mp4"), Keys: testKeys})
		if err == nil || !strings.Contains(err.Error(), "truncated") {
			t.Fatalf("got %v", err)
		}
		assertNoFiles(t, dir)
	})

	t.Run("flux missing", func(t *testing.T) {
		t.Setenv("FLUX_PATH", filepath.Join(t.TempDir(), "nope"))
		srv := contentServer(t, enc, nil)
		dir := t.TempDir()
		_, _, err := doParts(t, &Download{URL: srv.URL, Dest: filepath.Join(dir, "out.mp4"), Keys: testKeys})
		if err == nil || !strings.Contains(err.Error(), "flux not found") {
			t.Fatalf("got %v", err)
		}
		assertNoFiles(t, dir)
	})

	for mode, want := range map[string]string{"reject": "wrong key", "crash": "boom"} {
		t.Run(mode, func(t *testing.T) {
			useFakeFlux(t, mode)
			big, _ := fragmentedFile(100, 200_000, false)
			// Past the first batches, each chunk takes a second: 10s or more in
			// all if the download isn't stopped.
			srv := contentServer(t, big, func(w http.ResponseWriter, r *http.Request) bool {
				var from int
				fmt.Sscanf(r.Header.Get("Range"), "bytes=%d-", &from)
				if from > 3_000_000 {
					select {
					case <-time.After(time.Second):
					case <-r.Context().Done():
						return false
					}
				}
				return true
			})
			dir := t.TempDir()
			start := time.Now()
			_, _, err := doParts(t, &Download{URL: srv.URL, Dest: filepath.Join(dir, "out.mp4"), ChunkSize: 500_000, Concurrency: 2, Keys: testKeys})
			if err == nil || !strings.Contains(err.Error(), want) {
				t.Fatalf("want %q in the error, got %v", want, err)
			}
			if took := time.Since(start); took > 6*time.Second {
				t.Errorf("error took %s to surface", took)
			}
			assertNoFiles(t, dir)
		})
	}

	t.Run("cancelled", func(t *testing.T) {
		useFakeFlux(t, "ok")
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		srv := contentServer(t, enc, func(w http.ResponseWriter, r *http.Request) bool {
			if strings.HasPrefix(r.Header.Get("Range"), "bytes=50000-") {
				cancel()
				<-r.Context().Done()
				return false
			}
			return true
		})
		dir := t.TempDir()
		_, _, err := doParts(t, &Download{ctx: ctx, URL: srv.URL, Dest: filepath.Join(dir, "out.mp4"), ChunkSize: 1000, Concurrency: 4, Keys: testKeys})
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("want context.Canceled, got %v", err)
		}
		assertNoFiles(t, dir)
	})
}
