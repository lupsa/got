package got

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestKeyCheck(t *testing.T) {
	useFakeFlux(t, "ok")
	// Each fragment is a batch of its own.
	fragmented, _ := fragmentedFile(20, minDecryptBatch, false)
	indexed, _ := indexedFile{samples: 100, size: 300_000, indexFirst: true}.build()

	for name, tc := range map[string]struct {
		file              []byte
		skip              bool
		full, quick, none int // jobs; none is a minimum
	}{
		"fragmented":                 {fragmented, false, 1, 3, 16}, // batches 0, then 8, 16 and 19
		"fragmented, skipped":        {fragmented, true, 0, 0, 20},
		"one key per track":          {indexed, false, 1, 0, 5},
		"one key per track, skipped": {indexed, true, 0, 0, 5},
		"as a whole":                 {patterned(100_000), false, 1, 0, 0},
		"as a whole, skipped":        {patterned(100_000), true, 0, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			log := filepath.Join(dir, "log")
			t.Setenv("GOT_FAKE_FLUX_LOG", log)
			dl := &Download{URL: contentServer(t, tc.file, nil).URL, Dest: filepath.Join(dir, "out.mp4"), Keys: testKeys, SkipKeyCheck: tc.skip}
			if err := New().Do(dl); err != nil {
				t.Fatal(err)
			}
			b, err := os.ReadFile(log)
			if err != nil {
				t.Fatal(err)
			}
			got := string(b)
			full, quick, none := strings.Count(got, "full"), strings.Count(got, "quick"), strings.Count(got, "none")
			if full != tc.full || quick != tc.quick || none < tc.none {
				t.Errorf("%d full, %d quick and %d without, want %d, %d and %d", full, quick, none, tc.full, tc.quick, tc.none)
			}
			if full > 0 && !strings.HasPrefix(got, "full") {
				t.Error("it doesn't start with the full check")
			}
		})
	}
}

// With several keys for one ID, only the check can tell which one is right.
func TestKeyCheck_SharedKID(t *testing.T) {
	p := &fluxPool{skip: true, all: []*fluxWorker{{flux: &flux{keys: []string{"a:1", "a:2"}}}}}
	if got := p.check(noCheck); got != fullCheck {
		t.Errorf("got %v", got)
	}
}

// A job that fails while others are running, or done already, stops everything.
func TestDecrypt_LaterBatchFails(t *testing.T) {
	useFakeFlux(t, "ok")
	enc, _ := fragmentedFile(30, minDecryptBatch, false)
	bad := []byte("POISON")
	invert(bad)
	at := bytes.LastIndex(enc[:len(enc)/3], []byte("mdat")) + 100
	copy(enc[at:], bad)

	dir := t.TempDir()
	err := New().Do(&Download{URL: contentServer(t, enc, nil).URL, Dir: dir, Keys: testKeys})
	if err == nil || !strings.Contains(err.Error(), "bad batch") {
		t.Errorf("got %v", err)
	}
	assertNoFiles(t, dir)
}

// Jobs overtake each other. Each result must still end up in its own place.
func TestDecrypt_Concurrently(t *testing.T) {
	useFakeFlux(t, "ok")
	for name, abs := range map[string]bool{"": false, "absolute offsets": true} {
		t.Run(name, func(t *testing.T) {
			enc, clear := fragmentedFile(60, minDecryptBatch, abs)
			for i := 0; i < 3; i++ {
				dl := &Download{URL: contentServer(t, enc, nil).URL, Dest: filepath.Join(t.TempDir(), "out.mp4"), Keys: testKeys}
				if err := New().Do(dl); err != nil {
					t.Fatal(err)
				}
				if got, _ := os.ReadFile(dl.Dest); !bytes.Equal(got, clear) {
					t.Fatal("output differs from the clear file")
				}
				if dl.Decrypted() != uint64(len(enc)) {
					t.Fatal(fmt.Sprintf("counted %d of %d bytes", dl.Decrypted(), len(enc)))
				}
			}
		})
	}
}
