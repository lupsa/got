package got

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
)

// part is one byte range of the remote file and the local file it is saved to.
type part struct {
	r    Range
	path string
}

// DownloadPartsIntoFinalDir downloads init+segments (preferred via sidx) or falls
// back to d.chunks, in parallel, into a temp folder next to the final output path.
//
// Without keys, the parts are kept: the folder is renamed to "<final>.parts" and
// returned with the ordered list of part files (init first if present).
//
// With keys, the parts are streamed in order to Shaka Packager while they are
// still downloading. Only the decrypted file is kept, and its path is returned.
func (d *Download) DownloadPartsIntoFinalDir(ctx context.Context) (string, []string, error) {
	// Ensure Init() has run (Init fills d.info and d.chunks).
	if d.info == nil {
		if ctx != nil {
			d.ctx = ctx
		}
		if err := d.Init(); err != nil {
			return "", nil, err
		}
	}

	// We can only do chunk/segment style when rangeable.
	if !d.info.Rangeable {
		return "", nil, fmt.Errorf("server does not support ranges; cannot download parts")
	}

	if ctx == nil {
		ctx = d.ctx
	}

	finalPath := d.Path() // honors -d via d.Dir join
	tmpDir := finalPath + ".parts.tmp"
	finalDir := finalPath + ".parts"

	// Clean any previous tmp dir and ensure it exists.
	_ = os.RemoveAll(tmpDir)
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return "", nil, err
	}

	parts := d.buildPartsPlan(tmpDir)

	if len(d.Keys) > 0 {
		err := d.decryptParts(ctx, parts, tmpDir, finalPath)
		_ = os.RemoveAll(tmpDir)
		if err != nil {
			return "", nil, err
		}
		return finalPath, []string{finalPath}, nil
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	if err := d.downloadParts(runCtx, cancel, parts, nil); err != nil {
		_ = os.RemoveAll(tmpDir)
		return "", nil, err
	}

	_ = os.RemoveAll(finalDir) // overwrite existing
	if err := os.Rename(tmpDir, finalDir); err != nil {
		return "", nil, fmt.Errorf("downloaded parts to %q but failed to rename: %w", tmpDir, err)
	}

	files := make([]string, len(parts))
	for i, p := range parts {
		files[i] = filepath.Join(finalDir, filepath.Base(p.path))
	}
	return finalDir, files, nil
}

// downloadParts downloads all parts concurrently and cancels on the first error,
// which it returns. If ready is set, ready[i] is closed once part i is complete;
// it is never closed for a part that failed.
func (d *Download) downloadParts(ctx context.Context, cancel context.CancelFunc, parts []part, ready []chan struct{}) error {
	var (
		wg       sync.WaitGroup
		sem      = make(chan struct{}, d.Concurrency)
		once     sync.Once
		firstErr error
	)

	for i := range parts {
		sem <- struct{}{}
		if ctx.Err() != nil {
			break
		}
		wg.Add(1)

		go func(i int) {
			defer wg.Done()
			defer func() { <-sem }()

			if err := d.downloadPart(ctx, parts[i]); err != nil {
				once.Do(func() {
					firstErr = err
					cancel()
				})
				return
			}
			if ready != nil {
				close(ready[i])
			}
		}(i)
	}

	wg.Wait()

	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

func (d *Download) downloadPart(ctx context.Context, p part) error {
	f, err := os.Create(p.path)
	if err != nil {
		return err
	}
	if err := d.DownloadChunk(ctx, &Chunk{Start: uint64(p.r.Start), End: uint64(p.r.End)}, f); err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// decryptParts downloads parts in parallel and feeds them in order, through a
// FIFO, to Shaka Packager, which writes the decrypted file to finalPath.
func (d *Download) decryptParts(ctx context.Context, parts []part, tmpDir, finalPath string) error {
	keysArg, err := d.shakaKeysArg()
	if err != nil {
		return err
	}

	fifoPath := filepath.Join(tmpDir, "inpipe")
	if err := makeFIFO(fifoPath); err != nil {
		return fmt.Errorf("mkfifo %q: %w", fifoPath, err)
	}

	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	cmd := exec.CommandContext(runCtx, d.packagerPath(),
		fmt.Sprintf("in=%s,format=mp4,stream=%s,output=%s", fifoPath, d.streamType(), finalPath),
		"--enable_raw_key_decryption",
		"--keys", keysArg,
		"--temp_dir", tmpDir,
		"--io_cache_size", "134217728",
		"--v=0",
	)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start packager: %w", err)
	}

	ready := make([]chan struct{}, len(parts))
	for i := range ready {
		ready[i] = make(chan struct{})
	}

	var (
		opened  = make(chan struct{}) // the feeder is past opening the FIFO
		feedC   = make(chan error, 1)
		packC   = make(chan error, 1)
		feedErr error
		packErr error
	)

	go func() {
		err := feedParts(runCtx, fifoPath, parts, ready, opened)
		// A broken pipe means the packager quit; its own exit status says why.
		if err != nil && !errors.Is(err, syscall.EPIPE) {
			cancel()
		}
		feedC <- err
	}()

	go func() {
		err := cmd.Wait()
		if err != nil {
			// Stop downloading right away: nothing will read the parts.
			cancel()
		}
		unblockFIFOWriter(fifoPath, opened)
		packC <- err
	}()

	dlErr := d.downloadParts(runCtx, cancel, parts, ready)
	feedErr = <-feedC
	packErr = <-packC

	// Report the cause, not the cancellations that followed from it.
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case dlErr != nil && !errors.Is(dlErr, context.Canceled):
		return dlErr
	case feedErr != nil && !errors.Is(feedErr, context.Canceled) && !errors.Is(feedErr, syscall.EPIPE):
		return feedErr
	case packErr != nil:
		return fmt.Errorf("packager failed: %w", packErr)
	case feedErr != nil:
		return fmt.Errorf("packager stopped before reading the whole file: %w", feedErr)
	}
	return dlErr
}

// feedParts writes the parts to the FIFO in order, waiting for each one to be
// downloaded, and deletes each part once it has been consumed.
func feedParts(ctx context.Context, fifoPath string, parts []part, ready []chan struct{}, opened chan<- struct{}) error {
	w, err := os.OpenFile(fifoPath, os.O_WRONLY, 0600)
	close(opened)
	if err != nil {
		return fmt.Errorf("open fifo for write: %w", err)
	}
	defer w.Close()

	for i, p := range parts {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ready[i]:
		}

		f, err := os.Open(p.path)
		if err != nil {
			return fmt.Errorf("open part %d (%q): %w", i, p.path, err)
		}
		_, err = io.Copy(w, f)
		_ = f.Close()
		if err != nil {
			return fmt.Errorf("stream part %d to packager: %w", i, err)
		}
		_ = os.Remove(p.path)
	}
	return nil
}

// buildPartsPlan returns the ordered list of parts to download.
func (d *Download) buildPartsPlan(tmpDir string) []part {
	// Prefer sidx init+segments if present.
	if len(d.info.SidxAll) > 0 && d.info.SidxAll[0] != nil {
		sidx := d.info.SidxAll[0]

		parts := make([]part, 0, 1+len(sidx.Segments))
		parts = append(parts, part{r: sidx.Init, path: filepath.Join(tmpDir, "_init.mp4")})
		for i, seg := range sidx.Segments {
			parts = append(parts, part{r: seg, path: partPath(tmpDir, i, len(sidx.Segments))})
		}
		return parts
	}

	// Fallback: use computed d.chunks.
	parts := make([]part, 0, len(d.chunks))
	for i, ch := range d.chunks {
		parts = append(parts, part{
			r:    Range{Start: int64(ch.Start), End: int64(ch.End)},
			path: partPath(tmpDir, i, len(d.chunks)),
		})
	}
	return parts
}

// partPath zero-pads the index so that part files sort in order.
func partPath(dir string, i, total int) string {
	width := len(fmt.Sprint(total - 1))
	if width < 4 {
		width = 4
	}
	return filepath.Join(dir, fmt.Sprintf("%0*d.mp4s", width, i))
}
