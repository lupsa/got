package main

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/dustin/go-humanize"
	"github.com/melbahja/got"
	"gitlab.com/poldi1405/go-ansi"
	"gitlab.com/poldi1405/go-indicators/progress"
	"golang.org/x/term"
)

// How often to report progress if the output is a file or a pipe.
const logInterval = 10 * time.Second

// screen shows a status line that is updated in place, and lasting lines above it.
type screen struct {
	mu     sync.Mutex
	tty    bool
	shown  bool // there is a status line
	logged time.Time
}

func newScreen() *screen {
	return &screen{tty: term.IsTerminal(int(os.Stdout.Fd())), logged: time.Now()}
}

// width returns the number of columns, or 0 if the output isn't a terminal.
func (s *screen) width() int {
	if !s.tty {
		return 0
	}
	if width, _, err := term.GetSize(int(os.Stdout.Fd())); err == nil && width > 0 {
		return width
	}
	return 80
}

// status replaces the status line. Without a terminal there is no going back, so
// it adds a line now and then.
func (s *screen) status(line string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.tty {
		fmt.Print("\r", line, ansi.ClearRight())
		s.shown = true
	} else if time.Since(s.logged) >= logInterval {
		fmt.Println(line)
		s.logged = time.Now()
	}
}

// print adds a line that stays.
func (s *screen) print(line string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clear()
	fmt.Println(line)
	s.logged = time.Now()
}

func (s *screen) clear() {
	if s.shown {
		fmt.Print("\r", ansi.ClearLine())
		s.shown = false
	}
}

// Write lets logs and errors go to stderr without mixing with the status line.
func (s *screen) Write(b []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clear()
	return os.Stderr.Write(b)
}

// batch counts the files of one run.
type batch struct {
	screen *screen
	bar    progress.Progress
	n      int // the current file, from 1
	total  int // 0 if unknown
	size   uint64
	start  time.Time
	best   float64 // highest percentage shown for the current file

	decrypting bool // the current file is complete, except for this
}

func newBatch(s *screen) *batch {
	b := &batch{screen: s, start: time.Now()}
	b.bar.SetStyle(progressStyle)
	return b
}

// next starts a file. Nothing else can be shown until the server answers.
func (b *batch) next(URL string) {
	b.n++
	b.best, b.decrypting = 0, false
	if b.screen.tty {
		b.screen.status(fit(" "+b.label(fit(urlName(URL), 30))+"connecting...", b.screen.width()-2))
	}
}

// label tells the files apart, if there are several.
func (b *batch) label(name string) string {
	switch b.total {
	case 1:
		return ""
	case 0:
		return fmt.Sprintf("[%d] %s ", b.n, name)
	}
	return fmt.Sprintf("[%d/%d] %s ", b.n, b.total, name)
}

// update is the got.ProgressFunc.
func (b *batch) update(d *got.Download) {
	st := state{
		name:      printable(path.Base(filepath.ToSlash(d.Path()))),
		size:      d.Size(),
		speed:     d.Speed(),
		decrypt:   len(d.Keys) > 0,
		decrypted: d.Decrypted(),
	}
	st.total, st.exact = d.EstimatedSize()
	st.partsDone, st.parts = d.Parts()
	if st.decrypting() {
		st.speed = d.DecryptSpeed()
	}
	b.screen.status(b.line(b.screen.width(), st))
}

// done reports a finished file.
func (b *batch) done(d *got.Download) {
	b.size += d.Size()
	count := ""
	if b.total != 1 {
		count = strings.TrimSuffix(b.label(""), " ")
	}
	decrypted := ""
	if d.Decrypted() > 0 {
		decrypted = ", decrypted"
	}
	took := d.TotalCost()
	b.screen.print(fmt.Sprintf("%s%s: %s in %s (%s/s)%s", count, printable(d.Path()),
		humanize.Bytes(d.Size()), duration(took), humanize.Bytes(perSecond(d.Size(), took)), decrypted))
}

// finish sums up, if there was more than one file.
func (b *batch) finish() {
	if b.n > 1 {
		b.screen.print(fmt.Sprintf("%d files, %s in %s", b.n, humanize.Bytes(b.size), duration(time.Since(b.start))))
	}
}

// state is how far a download is.
type state struct {
	name             string
	size, total      uint64 // total is 0 if unknown
	exact            bool   // total is not an estimate
	speed            uint64 // of decryption once that is all that is left
	partsDone, parts int    // 0 for a plain download
	decrypt          bool
	decrypted        uint64
}

func (s state) complete() bool { return s.parts > 0 && s.partsDone == s.parts }

// decrypting reports whether all parts are there, so that the rest is up to Flux.
func (s state) decrypting() bool { return s.decrypt && s.complete() }

// line describes s in less than width columns. If width is 0, there is no limit,
// and no bar. The fields keep their width, so that the bar does too.
func (b *batch) line(width int, s state) string {
	action, size := "", s.size
	if s.decrypting() {
		if !b.decrypting {
			b.decrypting, b.best = true, 0
		}
		action, size = "decrypting ", min(s.decrypted, s.total)
	}

	var perc float64
	amount := fmt.Sprintf("%6s", humanize.Bytes(size))
	switch {
	case s.total > 0:
		about := ""
		if !s.exact {
			about = "~"
		}
		perc = percent(size, s.total)
		amount += "/" + about + humanize.Bytes(s.total)
	case s.parts > 0:
		perc = percent(uint64(s.partsDone), uint64(s.parts))
		amount += fmt.Sprintf(", part %d of %d", s.partsDone, s.parts)
	}
	// An estimated size may grow. Don't go backwards, and don't claim to be done.
	if !s.exact && !s.complete() {
		perc = min(perc, 99)
	}
	perc = max(perc, b.best)
	b.best = perc

	percentage, left := "", ""
	if s.total > 0 || s.parts > 0 {
		percentage = fmt.Sprintf("%5.1f%% ", perc)
	}
	speed := fmt.Sprintf("  %6s/s", humanize.Bytes(s.speed))
	amount += speed
	if s.total > 0 {
		t := "-:--"
		if s.speed > 0 {
			rest := (s.total - min(size, s.total) + s.speed - 1) / s.speed
			if rest < 100*3600 {
				t = clock(time.Duration(rest) * time.Second)
			}
		}
		left = fmt.Sprintf("  ETA %-5s", t)
	}
	long, short := "", ""
	if s.decrypt && !s.decrypting() && s.total > 0 {
		p := fmt.Sprintf("%.0f%%", percent(s.decrypted, s.total))
		long, short = fmt.Sprintf("  decrypted %-4s", p), fmt.Sprintf("  dec. %-4s", p)
	}

	if width == 0 {
		return strings.TrimRight(b.label(s.name)+action+strings.TrimLeft(percentage+amount+strings.TrimRight(left, " ")+long, " "), " ")
	}

	// Show as much as there is room for. Two columns stay free, as terminals differ
	// in when they wrap a line.
	for _, try := range []struct {
		name, bar int
		after     string
	}{
		{30, 12, amount + left + long},
		{14, 12, amount + left + long},
		{14, 10, amount + left + short},
		{10, 10, humanize.Bytes(s.total) + speed + left + short},
		{14, 0, amount + left + short},
		{14, 0, amount + left},
		{14, 0, amount},
		{0, 0, strings.TrimLeft(amount, " ")},
	} {
		label := ""
		if try.name > 0 {
			label = b.label(fit(s.name, try.name))
		}
		before := " " + label + action + percentage
		room := width - 2 - columns(before+try.after)
		if percentage == "" {
			try.bar = 0
		}
		if room < try.bar {
			continue
		}
		if try.bar == 0 {
			return before + try.after
		}
		b.bar.Width = min(room, 43) - 3 // for the brackets and a space
		return before + r + color(b.bar.GetBar(perc, 100)) + l + " " + try.after
	}
	return fit(strings.TrimSpace(percentage), width-2)
}

func percent(n, total uint64) float64 {
	if total == 0 {
		return 0
	}
	return min(float64(n)/float64(total)*100, 100)
}

func perSecond(n uint64, t time.Duration) uint64 {
	return uint64(float64(n) / max(t.Seconds(), 0.001))
}

// clock formats a remaining time like 1:02:03 or 2:03.
func clock(t time.Duration) string {
	h, m, s := int(t.Hours()), int(t.Minutes())%60, int(t.Seconds())%60
	if h > 0 {
		return fmt.Sprintf("%d:%02d:%02d", h, m, s)
	}
	return fmt.Sprintf("%d:%02d", m, s)
}

// duration formats an elapsed time like 1h2m3s or 2.3s.
func duration(t time.Duration) string {
	if t < 10*time.Second {
		return t.Round(100 * time.Millisecond).String()
	}
	return t.Round(time.Second).String()
}

// urlName returns the file name in a URL.
func urlName(URL string) string {
	u, err := url.Parse(URL)
	if err != nil {
		return ""
	}
	if name := path.Base(u.Path); name != "." && name != "/" {
		return printable(name)
	}
	return printable(u.Host)
}

// printable drops what could mess up the terminal. A server may choose the name.
func printable(s string) string {
	return strings.Map(func(c rune) rune {
		if !unicode.IsPrint(c) {
			return -1
		}
		return c
	}, s)
}

// columns estimates how wide s is on the screen. East Asian characters and emoji
// take up two columns.
func columns(s string) int {
	n := 0
	for _, c := range s {
		switch {
		case unicode.Is(unicode.Mn, c):
		case c >= 0x1100 && c <= 0x115f, c >= 0x2e80 && c <= 0xa4cf, c >= 0xac00 && c <= 0xd7a3,
			c >= 0xf900 && c <= 0xfaff, c >= 0xfe30 && c <= 0xfe6f, c >= 0xff00 && c <= 0xff60, c >= 0x1f300:
			n += 2
		default:
			n++
		}
	}
	return n
}

// fit shortens s to a number of columns. It keeps the end, where names in a series
// differ.
func fit(s string, width int) string {
	if columns(s) <= width {
		return s
	}
	width = max(width, 0)
	c := []rune(s)
	for len(c) > 0 && columns(string(c))+3 > width {
		c = c[1:]
	}
	return fmt.Sprintf("%.*s%s", min(width, 3), "...", string(c))
}

// withURL says which URL an error is about, unless it does so already or the user
// has stopped the download.
func withURL(URL string, err error) error {
	var urlErr *url.Error
	if err == nil || errors.Is(err, context.Canceled) || errors.As(err, &urlErr) || strings.Contains(err.Error(), URL) {
		return err
	}
	return fmt.Errorf("%s: %w", URL, err)
}
