package got

import (
	"bytes"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParsePlaylist(t *testing.T) {
	base, _ := url.Parse("https://example.com/video/index.m3u8?token=1")

	t.Run("parts", func(t *testing.T) {
		got, err := parsePlaylist("\ufeff#EXTM3U\r\n"+
			"#EXT-X-VERSION:7\r\n"+
			"#EXT-X-KEY:METHOD=SAMPLE-AES-CTR,URI=\"data:text/plain;base64,AA==\",KEYFORMAT=\"a,b\"\r\n"+
			"#EXT-X-MAP:URI=\"init.mp4\"\r\n"+
			"#EXTINF:4.0,\r\n0.m4s\r\n\r\n"+
			"#EXT-X-DISCONTINUITY\r\n#EXT-X-MAP:URI=\"init.mp4\"\r\n"+
			"#EXTINF:4.0,a title\r\n/other/1.m4s?x=a,b\r\n"+
			"#EXTINF:4.0,\r\nhttps://cdn.example.com/2.m4s\r\n"+
			"#EXT-X-ENDLIST", base)
		want := []Segment{
			{URL: "https://example.com/video/init.mp4"},
			{URL: "https://example.com/video/0.m4s"},
			{URL: "https://example.com/other/1.m4s?x=a,b"},
			{URL: "https://cdn.example.com/2.m4s"},
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("got %v, %v", got, err)
		}
	})

	t.Run("byte ranges", func(t *testing.T) {
		got, err := parsePlaylist(`#EXTM3U
#EXT-X-MAP:URI="v.mp4",BYTERANGE="100@0"
#EXTINF:4,
#EXT-X-BYTERANGE:50@100
v.mp4
#EXTINF:4,
#EXT-X-BYTERANGE:25
v.mp4
#EXTINF:4,
rest.mp4
#EXT-X-ENDLIST`, base)
		v := "https://example.com/video/v.mp4"
		want := []Segment{
			{URL: v, Range: &Range{0, 99}},
			{URL: v, Range: &Range{100, 149}},
			{URL: v, Range: &Range{150, 174}},
			{URL: "https://example.com/video/rest.mp4"},
		}
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("got %v, %v", got, err)
		}
	})

	for name, tc := range map[string]struct{ text, want string }{
		"not a playlist":     {"<html>", "not a playlist"},
		"empty":              {"#EXTM3U\n#EXT-X-ENDLIST", "no parts"},
		"init only":          {"#EXTM3U\n#EXT-X-MAP:URI=\"i.mp4\"\n#EXT-X-ENDLIST", "no parts"},
		"whole-part AES":     {"#EXTM3U\n#EXT-X-KEY:METHOD=AES-128,URI=\"k\"\n0.ts", "METHOD=AES-128"},
		"another init":       {"#EXTM3U\n#EXT-X-MAP:URI=\"a\"\n0.m4s\n#EXT-X-MAP:URI=\"b\"\n1.m4s", "init segment changes"},
		"master":             {"#EXTM3U\n#EXT-X-MEDIA:TYPE=AUDIO,NAME=\"en\",URI=\"en.m3u8\"\n#EXT-X-STREAM-INF:BANDWIDTH=9,RESOLUTION=2x1\nhd.m3u8", "https://example.com/video/en.m3u8 (audio en)\n  https://example.com/video/hd.m3u8 (2x1 9 bit/s)"},
		"bad range":          {"#EXTM3U\n#EXT-X-BYTERANGE:x@1\n0.m4s", "invalid byte range"},
		"range from nowhere": {"#EXTM3U\n#EXT-X-BYTERANGE:9@0\na.mp4\n#EXT-X-BYTERANGE:9\nb.mp4", "has no offset"},
	} {
		t.Run(name, func(t *testing.T) {
			if got, err := parsePlaylist(tc.text, base); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("want %q, got %v, %v", tc.want, got, err)
			}
		})
	}
}

// fileServer serves files by path. Like some servers, it ignores Range requests
// unless ranges is set.
func fileServer(t *testing.T, files map[string][]byte, ranges bool) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, ok := files[r.URL.Path]
		if !ok {
			http.NotFound(w, r)
			return
		}
		if !ranges {
			r.Header.Del("Range")
		}
		http.ServeContent(w, r, "file", time.Time{}, bytes.NewReader(b))
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// splitFile cuts a file made by fragmentedFile into its init and n parts.
func splitFile(b []byte, n int) [][]byte {
	at := bytes.Index(b, []byte("moof")) - 4
	out := [][]byte{b[:at]}
	fragments := bytes.Count(b, []byte("moof"))
	for i := 1; i < n; i++ {
		end := at
		for j := 0; j < fragments/n; j++ {
			end += 4 + bytes.Index(b[end+8:], []byte("moof"))
		}
		out = append(out, b[at:end])
		at = end
	}
	return append(out, b[at:])
}

func TestJoin(t *testing.T) {
	useFakeFlux(t, "ok")
	enc, clear := fragmentedFile(40, 90_000, false)
	split := splitFile(enc, 10)
	if !bytes.Equal(bytes.Join(split, nil), enc) {
		t.Fatal("bad test: the parts don't add up")
	}

	files := map[string][]byte{"/v/video.mp4": enc}
	whole := "#EXTM3U\n#EXT-X-MAP:URI=\"0.mp4\"\n"
	ranged := fmt.Sprintf("#EXTM3U\n#EXT-X-MAP:URI=\"video.mp4\",BYTERANGE=\"%d@0\"\n", len(split[0]))
	at := len(split[0])
	for i, p := range split {
		files[fmt.Sprintf("/v/%d.mp4", i)] = p
		if i > 0 {
			whole += fmt.Sprintf("#EXTINF:4,\n%d.mp4\n", i)
			ranged += fmt.Sprintf("#EXTINF:4,\n#EXT-X-BYTERANGE:%d@%d\nvideo.mp4\n", len(p), at)
			at += len(p)
		}
	}
	files["/v/whole.m3u8"] = []byte(whole + "#EXT-X-ENDLIST\n")
	files["/v/ranged.m3u8"] = []byte(ranged + "#EXT-X-ENDLIST\n")
	files["/v/list"] = files["/v/whole.m3u8"]

	plain := fileServer(t, files, false)
	withRanges := fileServer(t, files, true)

	var list []Segment
	for i := range split {
		list = append(list, Segment{URL: fmt.Sprintf("%s/v/%d.mp4", plain, i)})
	}

	for _, tc := range []struct {
		name string
		dl   Download
		want []byte
		file string
	}{
		{"playlist", Download{URL: plain + "/v/whole.m3u8?token=1", Keys: testKeys}, clear, "whole.mp4"},
		{"playlist with byte ranges", Download{URL: withRanges + "/v/ranged.m3u8", Keys: testKeys}, clear, "ranged.mp4"},
		{"playlist with another extension", Download{URL: plain + "/v/list", Playlist: true, Keys: testKeys}, clear, "got.mp4"},
		{"list of parts", Download{Segments: list, Keys: testKeys}, clear, "got.mp4"},
		{"output path", Download{Segments: list, Keys: testKeys, Dest: "a/b.m4v"}, clear, "a/b.m4v"},
		{"playlist without keys", Download{URL: plain + "/v/whole.m3u8", Playlist: true}, enc, "whole.mp4"},
		{"list without keys", Download{Segments: list}, enc, "got.mp4"},
		{"playlist as a file", Download{URL: withRanges + "/v/whole.m3u8"}, files["/v/whole.m3u8"], "whole.m3u8"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dl := tc.dl
			dl.Dir, dl.Concurrency = t.TempDir(), 4
			if err := New().Do(&dl); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(filepath.Join(dl.Dir, tc.file))
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, tc.want) {
				t.Errorf("wrong content: %d bytes, want %d", len(got), len(tc.want))
			}
			if e, _ := os.ReadDir(filepath.Dir(filepath.Join(dl.Dir, tc.file))); len(e) != 1 {
				t.Errorf("temp files were left behind: %v", e)
			}
		})
	}

	for name, tc := range map[string]struct {
		segments []Segment
		keys     []*RawKeys
		want     string
	}{
		"missing part":      {append(append([]Segment{}, list...), Segment{URL: plain + "/v/nope"}), testKeys, "part 12 of 12, " + plain + "/v/nope: response status code is not ok: 404"},
		"no init":           {list[1:], testKeys, "no init segment"},
		"complete files":    {[]Segment{{URL: plain + "/v/video.mp4"}, {URL: plain + "/v/video.mp4"}}, testKeys, "part 2 of 2 is an MP4 file of its own"},
		"complete, no keys": {[]Segment{{URL: plain + "/v/video.mp4"}, {URL: plain + "/v/video.mp4"}}, nil, "part 2 of 2 is an MP4 file of its own"},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			_, _, err := doParts(t, &Download{Segments: tc.segments, Keys: tc.keys, Dir: dir, Concurrency: 4})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
			assertNoFiles(t, dir)
		})
	}
}
