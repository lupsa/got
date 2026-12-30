package got

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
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

	// Keeping the parts makes no sense when there can be only one.
	if !d.info.Rangeable && len(d.segments) == 0 && len(d.Keys) == 0 {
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
	d.parts.reset(parts)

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
	return d.forEach(ctx, cancel, len(parts), func(ctx context.Context, i int) error {
		if err := d.downloadPart(ctx, i, parts[i]); err != nil {
			if len(d.segments) > 0 {
				err = fmt.Errorf("part %d of %d, %s: %w", i+1, len(parts), parts[i].url, err)
			}
			return err
		}
		if ready != nil {
			close(ready[i])
		}
		return nil
	})
}

func (d *Download) downloadPart(ctx context.Context, i int, p part) error {
	f, err := os.Create(p.path)
	if err != nil {
		return err
	}
	var c *Chunk
	if !p.whole {
		c = &Chunk{Start: uint64(p.r.Start), End: uint64(p.r.End)}
	}
	sized := func(n int64) { d.parts.set(i, n, false) }
	if err := d.transfer(ctx, p.url, c, io.MultiWriter(f, d), sized); err != nil {
		_ = f.Close()
		return err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	d.parts.set(i, st.Size(), true)
	return nil
}

// buildPartsPlan returns the ordered list of parts to download.
func (d *Download) buildPartsPlan(tmpDir string) []part {
	// The file already comes in parts.
	if len(d.segments) > 0 {
		var parts []part
		for _, s := range d.segments {
			if s.Range == nil {
				parts = append(parts, part{url: s.URL, whole: true})
				continue
			}
			// Ranges that follow each other don't need a request each.
			if n := len(parts); n > 0 {
				p := &parts[n-1]
				if !p.whole && p.url == s.URL && p.r.End+1 == s.Range.Start && s.Range.End-p.r.Start < int64(d.ChunkSize) {
					p.r.End = s.Range.End
					continue
				}
			}
			parts = append(parts, part{url: s.URL, r: *s.Range})
		}
		for i := range parts {
			parts[i].path = partPath(tmpDir, i, len(parts))
		}
		return parts
	}

	if !d.info.Rangeable {
		return []part{{url: d.URL, whole: true, path: partPath(tmpDir, 0, 1)}}
	}

	// Prefer sidx init+segments if present, for parts that are kept.
	if len(d.Keys) == 0 && len(d.info.SidxAll) > 0 && d.info.SidxAll[0] != nil {
		sidx := d.info.SidxAll[0]

		ranges := append([]Range(nil), sidx.Segments...)
		// The index may not cover the end of the file, or only the first segment if
		// each one has its own.
		next := sidx.Init.End + 1
		if len(ranges) > 0 {
			next = ranges[len(ranges)-1].End + 1
		}
		for size := int64(d.info.Size); next < size; next += int64(d.ChunkSize) {
			ranges = append(ranges, Range{Start: next, End: min(next+int64(d.ChunkSize), size) - 1})
		}

		parts := make([]part, 0, 1+len(ranges))
		parts = append(parts, part{url: d.URL, r: sidx.Init, path: filepath.Join(tmpDir, "_init.mp4")})
		for i, r := range ranges {
			parts = append(parts, part{url: d.URL, r: r, path: partPath(tmpDir, i, len(ranges))})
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
