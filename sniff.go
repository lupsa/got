package got

import (
	"bytes"
	"errors"
	"fmt"
	"strings"
	"unicode"
	"unicode/utf8"
)

// How much of the start of a file is needed to tell what it is.
const sniffSize = 512

// isSubtitles reports whether a file that starts like this is WebVTT, SRT or TTML.
// As plain text, these aren't encrypted, even if the video that they belong to is.
func isSubtitles(head []byte) bool {
	if len(head) >= 8 && isLeadingBox(string(head[4:8])) {
		return false // in an MP4 file
	}
	text := strings.TrimSpace(strings.TrimPrefix(string(head), "\ufeff"))
	return strings.HasPrefix(text, "WEBVTT") || strings.Contains(text, " --> ") ||
		strings.HasPrefix(text, "<") && (strings.Contains(text, "<tt ") || strings.Contains(text, "<tt:tt "))
}

// notEncrypted returns an error if a file that starts like this is certainly none
// that a key can be used for, such as an error page of the server. Otherwise, it's
// up to Flux.
func notEncrypted(head []byte) error {
	if len(head) >= 8 && isLeadingBox(string(head[4:8])) {
		return nil
	}
	text := strings.TrimSpace(strings.TrimPrefix(string(head), "\ufeff"))
	lower := strings.ToLower(text)

	switch {
	case len(head) == 0:
		return errors.New("the file is empty")
	case strings.HasPrefix(text, "#EXTM3U"):
		return errors.New("this is a playlist (.m3u8), not a video. To get what it lists, add --join")
	case strings.HasPrefix(text, "<") && strings.Contains(text, "<MPD"):
		return errors.New("this is a DASH manifest (.mpd), which isn't supported. Use the URLs of the video and the audio in it")
	case strings.HasPrefix(lower, "<!doctype html"), strings.HasPrefix(lower, "<html"):
		return errors.New("the server sent a web page, not a video. The URL may have expired, or need a header like Cookie or Referer (-H)")
	case strings.HasPrefix(text, "<?xml"), strings.HasPrefix(text, "<Error"), strings.HasPrefix(text, "{"):
		return fmt.Errorf("the server sent text, not a video. The URL may have expired. It starts with %s", start(text))
	case len(head) > 188 && head[0] == 0x47 && head[188] == 0x47:
		return errors.New("this is an MPEG-TS file (.ts), and only MP4 can be decrypted with this kind of key. If it isn't encrypted, leave out the key")
	case bytes.HasPrefix(head, []byte("ID3")), len(head) > 1 && head[0] == 0xff && head[1]&0xf6 == 0xf0:
		return errors.New("this is plain AAC or MP3 audio, and only MP4 can be decrypted with this kind of key. If it isn't encrypted, leave out the key")
	}
	return nil
}

// start quotes the beginning of a file for an error message.
func start(s string) string {
	n := 80
	if strings.IndexFunc(s[:min(16, len(s))], unicode.IsControl) >= 0 || !utf8.ValidString(s[:min(16, len(s))]) {
		n = 16 // not a text
	}
	if len(s) > n {
		return fmt.Sprintf("%q...", s[:n])
	}
	return fmt.Sprintf("%q", s)
}
