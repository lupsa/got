package got

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
)

// part is one piece of the remote file and the local file it is saved to.
type part struct {
	url   string
	r     Range
	whole bool // all of url, so r is not set
	path  string
}

// DownloadPartsIntoFinalDir downloads init+segments (preferred via sidx) or falls
// back to d.chunks, in parallel, into a temp folder next to the final output path.
//
// Without keys, the parts are kept: the folder is renamed to "<final>.parts" and
// returned with the ordered list of part files (init first if present).
//
// With keys, the parts are decrypted with Flux while the rest is downloading.
// Only the decrypted file is kept, and its path is returned.
//
// If the file is stored in pieces (see Segments and Playlist), those are the
// parts. They are always joined into one file, with or without keys.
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

	// We can only split a file ourselves when rangeable.
	if !d.info.Rangeable && len(d.segments) == 0 {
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

	if len(d.Keys) > 0 || len(d.segments) > 0 {
		err := d.joinParts(ctx, parts, tmpDir, finalPath)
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
				if len(d.segments) > 0 {
					err = fmt.Errorf("part %d of %d, %s: %w", i+1, len(parts), parts[i].url, err)
				}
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
	if p.whole {
		err = d.downloadWhole(ctx, p.url, f)
	} else {
		err = d.downloadRange(ctx, p.url, &Chunk{Start: uint64(p.r.Start), End: uint64(p.r.End)}, f)
	}
	if err != nil {
		_ = f.Close()
		return err
	}
	return f.Close()
}

// buildPartsPlan returns the ordered list of parts to download.
func (d *Download) buildPartsPlan(tmpDir string) []part {
	// The file already comes in parts.
	if len(d.segments) > 0 {
		parts := make([]part, len(d.segments))
		for i, s := range d.segments {
			parts[i] = part{url: s.URL, whole: s.Range == nil, path: partPath(tmpDir, i, len(parts))}
			if s.Range != nil {
				parts[i].r = *s.Range
			}
		}
		return parts
	}

	// Prefer sidx init+segments if present.
	if len(d.info.SidxAll) > 0 && d.info.SidxAll[0] != nil {
		sidx := d.info.SidxAll[0]

		parts := make([]part, 0, 1+len(sidx.Segments))
		parts = append(parts, part{url: d.URL, r: sidx.Init, path: filepath.Join(tmpDir, "_init.mp4")})
		for i, seg := range sidx.Segments {
			parts = append(parts, part{url: d.URL, r: seg, path: partPath(tmpDir, i, len(sidx.Segments)+1)})
		}
		// The index may not cover the end of the file.
		if next := parts[len(parts)-1].r.End + 1; next < int64(d.info.Size) {
			parts = append(parts, part{
				url:  d.URL,
				r:    Range{Start: next, End: int64(d.info.Size) - 1},
				path: partPath(tmpDir, len(sidx.Segments), len(sidx.Segments)+1),
			})
		}
		return parts
	}

	// Fallback: use computed d.chunks.
	parts := make([]part, 0, len(d.chunks))
	for i, ch := range d.chunks {
		parts = append(parts, part{
			url:  d.URL,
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
