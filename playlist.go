package got

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"reflect"
	"strconv"
	"strings"
)

// Far more than a real playlist needs. This only guards against other files.
const maxPlaylistSize = 16 << 20

// Segment is one part of a file that is stored in pieces.
type Segment struct {
	URL   string
	Range *Range // nil for all of URL
}

// isPlaylistURL reports whether URL names an HLS playlist.
func isPlaylistURL(URL string) bool {
	u, err := url.Parse(URL)
	return err == nil && strings.EqualFold(path.Ext(u.Path), ".m3u8")
}

// segmentsSize adds up the byte ranges, and reports whether that is all of it.
func segmentsSize(segments []Segment) (size uint64, all bool) {
	all = true
	for _, s := range segments {
		if s.Range == nil {
			all = false
			continue
		}
		size += uint64(s.Range.End - s.Range.Start + 1)
	}
	return size, all
}

// fetchPlaylist downloads the playlist at d.URL and returns the parts it lists.
func (d *Download) fetchPlaylist() ([]Segment, error) {
	var (
		b    []byte
		base *url.URL
	)
	err := retry(d.ctx, probeTries, func() (bool, error) {
		return false, d.do(d.ctx, d.URL, d.Header, func(res *http.Response, body io.Reader) (err error) {
			if res.StatusCode != http.StatusOK {
				return newStatusError("response status code is not ok:", res)
			}
			base = res.Request.URL // where it was found, after any redirect
			b, err = io.ReadAll(io.LimitReader(body, maxPlaylistSize+1))
			return err
		})
	})
	if err == nil && len(b) > maxPlaylistSize {
		err = fmt.Errorf("it is larger than %d MiB", maxPlaylistSize>>20)
	}
	if err != nil {
		return nil, fmt.Errorf("playlist: %w", err)
	}

	segments, err := parsePlaylist(string(b), base)
	if err != nil {
		return nil, fmt.Errorf("playlist: %w", err)
	}
	return segments, nil
}

// parsePlaylist returns the parts listed in an HLS media playlist (RFC 8216), in
// order and with the init segment first.
func parsePlaylist(text string, base *url.URL) ([]Segment, error) {
	text = strings.TrimPrefix(text, "\ufeff")
	if !strings.HasPrefix(text, "#EXTM3U") {
		return nil, errors.New("not a playlist: it doesn't start with #EXTM3U")
	}

	var (
		segments  []Segment
		init      *Segment
		media     int
		byteRange string   // applies to the next part
		variant   string   // label of the next link, in a master playlist
		choices   []string // links found in a master playlist
		ended     bool
	)

	for _, line := range strings.Split(text, "\n") {
		line = strings.TrimSpace(line)
		tag, value, _ := strings.Cut(line, ":")

		switch {
		case line == "":

		case tag == "#EXT-X-STREAM-INF":
			attrs := playlistAttrs(value)
			variant = strings.TrimSpace(attrs["RESOLUTION"] + " " + attrs["BANDWIDTH"] + " bit/s")

		case tag == "#EXT-X-MEDIA":
			if attrs := playlistAttrs(value); attrs["URI"] != "" {
				u, err := base.Parse(attrs["URI"])
				if err != nil {
					return nil, err
				}
				choices = append(choices, fmt.Sprintf("%s (%s %s)", u, strings.ToLower(attrs["TYPE"]), attrs["NAME"]))
			}

		case tag == "#EXT-X-KEY":
			// AES-128 and the like encrypt whole parts. Everything else encrypts
			// the samples inside, which is Flux's job.
			if m := playlistAttrs(value)["METHOD"]; strings.HasPrefix(m, "AES-") {
				return nil, fmt.Errorf("METHOD=%s is not supported, only parts encrypted with CENC (cenc, cbcs) are", m)
			}

		case tag == "#EXT-X-MAP":
			attrs := playlistAttrs(value)
			if attrs["URI"] == "" {
				return nil, errors.New("#EXT-X-MAP has no URI")
			}
			m, err := newSegment(base, attrs["URI"], attrs["BYTERANGE"], nil)
			if err != nil {
				return nil, err
			}
			if init != nil && reflect.DeepEqual(m, *init) {
				continue // said again, e.g. after a discontinuity
			}
			if len(segments) > 0 {
				return nil, errors.New("the init segment changes along the way, so the parts don't make up one file")
			}
			init = &m
			segments = append(segments, m)

		case tag == "#EXT-X-BYTERANGE":
			byteRange = value

		case tag == "#EXT-X-ENDLIST":
			ended = true

		case strings.HasPrefix(line, "#"):

		case variant != "":
			u, err := base.Parse(line)
			if err != nil {
				return nil, err
			}
			choices = append(choices, fmt.Sprintf("%s (%s)", u, variant))
			variant = ""

		default:
			var prev *Segment
			if media > 0 {
				prev = &segments[len(segments)-1]
			}
			s, err := newSegment(base, line, byteRange, prev)
			if err != nil {
				return nil, err
			}
			segments = append(segments, s)
			media++
			byteRange = ""
		}
	}

	if len(choices) > 0 {
		return nil, fmt.Errorf("this is a master playlist, use one of the playlists in it:\n  %s", strings.Join(choices, "\n  "))
	}
	if media == 0 {
		return nil, errors.New("no parts in it")
	}
	if !ended {
		logWarn("The playlist has no #EXT-X-ENDLIST, so more parts may follow. Only those listed now are used.")
	}
	return segments, nil
}

// newSegment resolves a link and its byte range, "length[@offset]" or empty. With
// no offset, the range continues where the previous part ended.
func newSegment(base *url.URL, link, byteRange string, prev *Segment) (Segment, error) {
	u, err := base.Parse(link)
	if err != nil {
		return Segment{}, err
	}
	s := Segment{URL: u.String()}
	if byteRange == "" {
		return s, nil
	}

	length, offset, hasOffset := strings.Cut(strings.TrimSpace(byteRange), "@")
	n, err := strconv.ParseInt(length, 10, 64)
	var at int64
	if err == nil && hasOffset {
		at, err = strconv.ParseInt(offset, 10, 64)
	}
	if err != nil || n <= 0 || at < 0 || at+n < 0 {
		return Segment{}, fmt.Errorf("invalid byte range %q", byteRange)
	}
	if !hasOffset && prev != nil {
		if prev.URL != s.URL || prev.Range == nil {
			return Segment{}, fmt.Errorf("byte range %q has no offset, and doesn't follow another range of the same file", byteRange)
		}
		at = prev.Range.End + 1
	}
	s.Range = &Range{Start: at, End: at + n - 1}
	return s, nil
}

// playlistAttrs parses NAME=value,NAME="quoted, value".
func playlistAttrs(s string) map[string]string {
	attrs := map[string]string{}
	for s != "" {
		name, rest, ok := strings.Cut(s, "=")
		if !ok {
			break
		}
		var value string
		if strings.HasPrefix(rest, `"`) {
			value, rest, _ = strings.Cut(rest[1:], `"`)
			_, s, _ = strings.Cut(rest, ",")
		} else {
			value, s, _ = strings.Cut(rest, ",")
		}
		attrs[strings.TrimSpace(name)] = strings.TrimSpace(value)
	}
	return attrs
}
