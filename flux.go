package got

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"time"
)

// fluxPath returns the Flux binary (https://github.com/AstraeLabs/Flux).
// Set FLUX_PATH to override the lookup in PATH.
func fluxPath() string {
	if v := os.Getenv("FLUX_PATH"); v != "" {
		return v
	}
	return "flux"
}

// fluxKeys returns the keys in the KID:KEY form that Flux expects.
func fluxKeys(keys []*RawKeys) ([]string, error) {
	out := make([]string, 0, len(keys))
	for i, k := range keys {
		kid, key := strings.TrimSpace(k.Kid), strings.TrimSpace(k.Key)
		if kid == "" || key == "" {
			return nil, fmt.Errorf("empty kid/key at index %d", i)
		}
		out = append(out, kid+":"+key)
	}
	return out, nil
}

// flux is a running "flux --daemon" process. It handles one job at a time.
type flux struct {
	cmd    *exec.Cmd
	stdin  io.WriteCloser
	stdout *bufio.Reader
	stderr tailBuffer
	keys   []string
}

type fluxJob struct {
	Input   string   `json:"input"`
	Output  string   `json:"output,omitempty"`
	InPlace bool     `json:"in_place,omitempty"`
	Keys    []string `json:"keys"`

	SkipKeyCheck bool   `json:"skip_key_sanity_check,omitempty"`
	FFmpegPath   string `json:"ffmpeg_path,omitempty"`
}

// keyCheck says how to find out if a key is wrong. Decryption itself can't tell, and
// would only return garbage.
type keyCheck int

const (
	noCheck    keyCheck = iota
	quickCheck          // what Flux can check by itself, which is most formats
	fullCheck           // start ffmpeg for the others, like 5.1 audio, which takes a while
)

// startFlux starts the daemon. Keys are sent over stdin, so they don't show up
// in the process list.
func startFlux(ctx context.Context, keys []*RawKeys) (*flux, error) {
	k, err := fluxKeys(keys)
	if err != nil {
		return nil, err
	}

	f := &flux{keys: k}
	f.cmd = exec.CommandContext(ctx, fluxPath(), "--daemon")
	f.cmd.Stderr = &f.stderr
	// Don't wait forever for a grandchild (Flux may run ffmpeg) after a kill.
	f.cmd.WaitDelay = 2 * time.Second

	if f.stdin, err = f.cmd.StdinPipe(); err != nil {
		return nil, err
	}
	stdout, err := f.cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	f.stdout = bufio.NewReader(stdout)

	if err := f.cmd.Start(); err != nil {
		if errors.Is(err, exec.ErrNotFound) || errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("flux not found: install it from https://github.com/AstraeLabs/Flux, or set FLUX_PATH: %w", err)
		}
		return nil, fmt.Errorf("start flux: %w", err)
	}
	return f, nil
}

// decryptInPlace decrypts a fragmented MP4 without changing its size or layout.
func (f *flux) decryptInPlace(path string, check keyCheck) error {
	job := fluxJob{Input: path, InPlace: true, SkipKeyCheck: check == noCheck}
	if check == quickCheck {
		job.FFmpegPath = path + ".none" // Flux goes without if there is no such file
	}
	return f.do(job)
}

// sharedKID reports whether there are several keys with the same ID.
func (f *flux) sharedKID() bool {
	seen := map[string]bool{}
	for _, k := range f.keys {
		kid, _, _ := strings.Cut(k, ":")
		kid = strings.ToLower(strings.ReplaceAll(kid, "-", ""))
		if seen[kid] {
			return true
		}
		seen[kid] = true
	}
	return false
}

// decryptFile decrypts a whole file of any kind that Flux supports.
func (f *flux) decryptFile(in, out string, check keyCheck) error {
	return f.do(fluxJob{Input: in, Output: out, SkipKeyCheck: check == noCheck})
}

func (f *flux) do(job fluxJob) error {
	job.Keys = f.keys
	line, err := json.Marshal(job)
	if err != nil {
		return err
	}
	if _, err := f.stdin.Write(append(line, '\n')); err != nil {
		return f.died(err)
	}
	reply, err := f.stdout.ReadBytes('\n')
	if err != nil {
		return f.died(err)
	}

	var res struct {
		OK    bool   `json:"ok"`
		Error string `json:"error"`
	}
	if err := json.Unmarshal(reply, &res); err != nil {
		return fmt.Errorf("unexpected reply from flux: %q", bytes.TrimSpace(reply))
	}
	if !res.OK {
		return fmt.Errorf("flux: %s", res.Error)
	}
	return nil
}

// died explains why the daemon stopped answering.
func (f *flux) died(err error) error {
	_ = f.stdin.Close()
	if waitErr := f.cmd.Wait(); waitErr != nil {
		err = waitErr
	}
	return fmt.Errorf("flux stopped unexpectedly: %w\n%s", err, f.stderr.String())
}

// close ends the daemon. It is safe to call after died.
func (f *flux) close() {
	_ = f.stdin.Close()
	_ = f.cmd.Wait()
}

// fluxPool runs several daemons, to decrypt pieces of a file at the same time.
type fluxPool struct {
	ctx  context.Context
	keys []*RawKeys
	dir  string // for work files
	skip bool   // never check the keys
	all  []*fluxWorker
	free chan *fluxWorker
}

type fluxWorker struct {
	*flux
	workPath string
}

// maxFluxWorkers is how many daemons there may be. Each one uses several threads.
func maxFluxWorkers() int { return min(max(runtime.NumCPU(), 2), 8) }

// newFluxPool starts one daemon. Others follow if they are needed.
func newFluxPool(ctx context.Context, keys []*RawKeys, dir string, skipCheck bool) (*fluxPool, error) {
	p := &fluxPool{ctx: ctx, keys: keys, dir: dir, skip: skipCheck, free: make(chan *fluxWorker, maxFluxWorkers())}
	w, err := p.start()
	if err != nil {
		return nil, err
	}
	p.put(w)
	return p, nil
}

func (p *fluxPool) start() (*fluxWorker, error) {
	f, err := startFlux(p.ctx, p.keys)
	if err != nil {
		return nil, err
	}
	w := &fluxWorker{f, filepath.Join(p.dir, fmt.Sprintf("work%d.mp4", len(p.all)))}
	p.all = append(p.all, w)
	return w, nil
}

// get returns a daemon that has nothing to do, and waits for one if it has to. It
// must not be called by several goroutines at once.
func (p *fluxPool) get() (*fluxWorker, error) {
	select {
	case w := <-p.free:
		return w, nil
	default:
	}
	if len(p.all) < cap(p.free) {
		return p.start()
	}
	select {
	case w := <-p.free:
		return w, nil
	case <-p.ctx.Done():
		return nil, p.ctx.Err()
	}
}

func (p *fluxPool) put(w *fluxWorker) { p.free <- w }

// check returns how to check the keys, given how it would be done by default.
func (p *fluxPool) check(c keyCheck) keyCheck {
	switch {
	case p.sharedKID(): // the check is what finds the right key among several
		return fullCheck
	case p.skip:
		return noCheck
	}
	return c
}

// sharedKID reports whether there are several keys with the same ID.
func (p *fluxPool) sharedKID() bool { return p.all[0].sharedKID() }

// close ends all daemons.
func (p *fluxPool) close() {
	for _, w := range p.all {
		w.close()
	}
}

// tailBuffer keeps the last few KiB written to it.
type tailBuffer struct{ b []byte }

func (t *tailBuffer) Write(p []byte) (int, error) {
	const max = 4096
	t.b = append(t.b, p...)
	if len(t.b) > max {
		t.b = append([]byte(nil), t.b[len(t.b)-max:]...)
	}
	return len(p), nil
}

func (t *tailBuffer) String() string { return strings.TrimSpace(string(t.b)) }
