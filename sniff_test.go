package got

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

func TestDecrypt_NotEncrypted(t *testing.T) {
	useFakeFlux(t, "ok")
	ts := make([]byte, 3*188)
	for i := 0; i < len(ts); i += 188 {
		ts[i] = 0x47
	}
	for name, tc := range map[string]struct{ file, want string }{
		"empty":     {"", "is empty"},
		"playlist":  {"#EXTM3U\n#EXTINF:4,\n0.ts\n", "add --join"},
		"manifest":  {`<?xml version="1.0"?><MPD type="static"/>`, "DASH manifest"},
		"web page":  {"\n<!DOCTYPE html><html>", "web page"},
		"xml error": {`<?xml version="1.0"?><Error><Code>AccessDenied</Code></Error>`, "AccessDenied"},
		"json":      {`{"error":"expired"}`, "expired"},
		"ts":        {string(ts), "MPEG-TS"},
		"aac":       {"\xff\xf1\x50\x80\x00\x1f\xfc", "AAC"},
	} {
		t.Run(name, func(t *testing.T) {
			var requests int64
			srv := contentServer(t, []byte(tc.file), func(http.ResponseWriter, *http.Request) bool {
				atomic.AddInt64(&requests, 1)
				return true
			})
			for _, dl := range []*Download{{URL: srv.URL}, {Segments: []Segment{{URL: srv.URL}, {URL: srv.URL}}}} {
				dl.Dir, dl.Keys = t.TempDir(), testKeys
				err := New().Do(dl)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Errorf("want %q, got %v", tc.want, err)
				}
				if err != nil && len(dl.Segments) > 0 && !strings.Contains(err.Error(), srv.URL+" (first of 2 parts)") {
					t.Errorf("which part? %v", err)
				}
				assertNoFiles(t, dl.Dir)
			}
		})
	}
}

// Subtitles come out as they are, so that one command does for all tracks.
func TestDecrypt_Subtitles(t *testing.T) {
	useFakeFlux(t, "reject") // Flux must not see them
	for name, file := range map[string]string{
		"vtt":  "WEBVTT\n\n00:01.000 --> 00:02.000\nHi\n",
		"bom":  "\ufeffWEBVTT - title\r\n\r\n" + strings.Repeat("00:01.000 --> 00:02.000\r\nHi\r\n\r\n", 1000),
		"tiny": "WEBVTT",
		"srt":  "1\n00:00:01,000 --> 00:00:02,000\nHi\n",
		"ttml": `<?xml version="1.0"?><tt xmlns="http://www.w3.org/ns/ttml"/>`,
	} {
		t.Run(name, func(t *testing.T) {
			files := map[string][]byte{"/a.vtt": []byte(file), "/subs.m3u8": []byte("#EXTM3U\n#EXTINF:4,\na.vtt\n#EXTINF:4,\na.vtt\n#EXT-X-ENDLIST")}
			for _, ranges := range []bool{true, false} {
				srv := fileServer(t, files, ranges)
				for _, tc := range []struct {
					dl         Download
					name, want string
				}{
					{Download{URL: srv + "/a.vtt", ChunkSize: 1000}, "a.vtt", file},
					{Download{Segments: []Segment{{URL: srv + "/a.vtt"}, {URL: srv + "/a.vtt"}}}, "got.vtt", file + file},
					{Download{URL: srv + "/subs.m3u8"}, "subs.vtt", file + file},
				} {
					dl := tc.dl
					dl.Dir, dl.Keys = t.TempDir(), testKeys
					if err := New().Do(&dl); err != nil {
						t.Fatal(err)
					}
					if got, err := os.ReadFile(filepath.Join(dl.Dir, tc.name)); err != nil || string(got) != tc.want {
						t.Errorf("%s: %v, %d bytes, want %d", tc.name, err, len(got), len(tc.want))
					}
					if dl.Decrypted() != 0 {
						t.Error("it claims to be decrypted")
					}
				}
			}
		})
	}
}

func TestNotEncrypted_LeavesVideoAlone(t *testing.T) {
	enc, _ := fragmentedFile(1, 100, false)
	text := makeBox("free", []byte("WEBVTT 00:01.000 --> 00:02.000 <html>"))
	for name, head := range map[string][]byte{"mp4": enc, "text in a box": text, "webm": []byte("\x1aE\xdf\xa3\x01"), "unknown": patterned(sniffSize)} {
		if err := notEncrypted(head); err != nil {
			t.Errorf("%s: %v", name, err)
		}
		if isSubtitles(head) {
			t.Errorf("%s: taken for subtitles", name)
		}
	}
}

func TestStart(t *testing.T) {
	for in, want := range map[string]string{
		"abc":                                 `"abc"`,
		strings.Repeat("a", 100):              `"` + strings.Repeat("a", 80) + `"...`,
		"\x00\x01" + "0123456789abcdefghijkl": `"\x00\x010123456789abcd"...`,
	} {
		if got := start(in); got != want {
			t.Errorf("got %s, want %s", got, want)
		}
	}
}
