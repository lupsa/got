package got

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

const (
	// Fragments are grouped up to this size, so that files made of many tiny
	// fragments don't need one job for each.
	minDecryptBatch = 1 << 20

	// A real init segment is far smaller. This only guards against bad input.
	maxInitSize = 64 << 20
)

// joinParts downloads parts in parallel and puts them together in order as they
// arrive, decrypted if there are keys. The result appears at finalPath only once
// it is complete.
func (d *Download) joinParts(ctx context.Context, parts []part, tmpDir, finalPath string) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Start Flux first: if it's missing, say so before downloading anything.
	var fx *flux
	if len(d.Keys) > 0 {
		var err error
		if fx, err = startFlux(runCtx, d.Keys); err != nil {
			return err
		}
		defer fx.close()
		defer cancel()
	}

	ready := make([]chan struct{}, len(parts))
	for i := range ready {
		ready[i] = make(chan struct{})
	}

	outPath := filepath.Join(tmpDir, "decrypted.mp4")
	outC := make(chan error, 1)
	go func() {
		src := &partsReader{ctx: runCtx, parts: parts, ready: ready}
		defer src.Close()
		var err error
		if fx == nil {
			err = saveStream(src, outPath)
		} else if err = decryptStream(src, fx, filepath.Join(tmpDir, "work.mp4"), outPath); err != nil {
			err = fmt.Errorf("decrypt: %w", err)
		}
		if err != nil {
			cancel() // stop downloading right away
		}
		outC <- err
	}()

	dlErr := d.downloadParts(runCtx, cancel, parts, ready)
	outErr := <-outC

	// Report the cause, not the cancellations that followed from it.
	switch {
	case ctx.Err() != nil:
		return ctx.Err()
	case dlErr != nil && !errors.Is(dlErr, context.Canceled):
		return dlErr
	case outErr != nil:
		return outErr
	case dlErr != nil:
		return dlErr
	}
	return os.Rename(outPath, finalPath)
}

// partsReader reads the parts as one stream. It waits for each part to be
// downloaded and deletes it once it has been read.
type partsReader struct {
	ctx   context.Context
	parts []part
	ready []chan struct{}
	next  int
	cur   *os.File
}

func (r *partsReader) Read(b []byte) (int, error) {
	for {
		if r.cur == nil {
			if r.next == len(r.parts) {
				return 0, io.EOF
			}
			select {
			case <-r.ctx.Done():
				return 0, r.ctx.Err()
			case <-r.ready[r.next]:
			}
			f, err := os.Open(r.parts[r.next].path)
			if err != nil {
				return 0, err
			}
			r.cur = f
			r.next++
			if r.next > 1 && isWholeMP4(f) {
				return 0, fmt.Errorf("part %d of %d is an MP4 file of its own, not a piece of the first one", r.next, len(r.parts))
			}
		}

		n, err := r.cur.Read(b)
		if err == io.EOF {
			r.Close()
			if n == 0 {
				continue
			}
			err = nil
		}
		return n, err
	}
}

// isWholeMP4 reports whether f starts like an MP4 file does, rather than like a
// piece of one. Joined files would play only up to the end of the first.
func isWholeMP4(f *os.File) bool {
	hdr := make([]byte, 8)
	_, err := f.ReadAt(hdr, 0)
	return err == nil && string(hdr[4:]) == "ftyp"
}

// Close closes and deletes the part being read, if any.
func (r *partsReader) Close() error {
	if r.cur == nil {
		return nil
	}
	name := r.cur.Name()
	_ = r.cur.Close()
	r.cur = nil
	return os.Remove(name)
}

// decryptStream reads an encrypted file from src and writes the decrypted one to
// outPath.
//
// A fragmented MP4 is decrypted fragment by fragment while it is being read, and
// comes out with the same size and layout, so its segment index stays valid. Any
// other file can only be decrypted once all of it is there.
func decryptStream(src io.Reader, fx *flux, workPath, outPath string) error {
	s := &fragmentStream{src: src, fx: fx, workPath: workPath}

	out, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer out.Close()
	s.out = out

	fragmented, err := s.run()
	if err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if !fragmented {
		if err := fx.decryptFile(workPath, outPath); err != nil {
			return err
		}
	}
	return os.Remove(workPath)
}

// saveStream writes src to a new file.
func saveStream(src io.Reader, path string) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := io.Copy(f, src); err != nil {
		return err
	}
	return f.Close()
}

type fragmentStream struct {
	src      io.Reader
	fx       *flux
	workPath string
	out      *os.File

	init    []byte // everything before the first fragment, still encrypted
	batch   bytes.Buffer
	batchAt int64 // offset of the batch in the file
	hasMoov bool  // the init has the track info that decryption needs
	wrote   bool  // the clear init has been written to out
	hasMoof bool  // the batch holds at least one fragment
	hasMdat bool  // the last fragment in the batch has its data
	absBase bool  // a fragment in the batch refers to absolute file offsets
}

// run reports false if the file isn't a fragmented MP4. All of it is then in
// workPath, still encrypted.
func (s *fragmentStream) run() (bool, error) {
	fragmented := false

	for {
		hdr, typ, size, err := readBoxHeader(s.src)
		if err == io.EOF && len(hdr) == 0 {
			break
		}
		if err != nil && !(err == io.ErrUnexpectedEOF && !fragmented) {
			return false, fmt.Errorf("read box header: %w", err)
		}

		if !fragmented {
			if err != nil || typ == "mdat" || (len(s.init) == 0 && !isLeadingBox(typ)) {
				return false, s.spoolRest(hdr)
			}
			if typ != "moof" {
				s.hasMoov = s.hasMoov || typ == "moov"
				if err := s.readBody(hdr, size, func(b []byte) error {
					if len(s.init)+len(b) > maxInitSize {
						return fmt.Errorf("init segment is larger than %d MiB", maxInitSize>>20)
					}
					s.init = append(s.init, b...)
					return nil
				}); err != nil {
					return false, err
				}
				continue
			}
			if !s.hasMoov {
				return false, errors.New("there is no init segment (moov) before the first fragment; in a list of parts, it goes first")
			}
			fragmented = true
			s.batchAt = int64(len(s.init))
		}

		// Anything but more media data starts something new, so what we have is
		// complete.
		if typ != "mdat" && s.hasMdat && s.batch.Len() >= minDecryptBatch {
			if err := s.flush(); err != nil {
				return false, err
			}
		}

		start := s.batch.Len()
		if err := s.readBody(hdr, size, func(b []byte) error {
			s.batch.Write(b)
			return nil
		}); err != nil {
			return false, err
		}
		switch typ {
		case "moof":
			s.hasMoof, s.hasMdat = true, false
			s.absBase = s.absBase || usesAbsoluteOffsets(s.batch.Bytes()[start+len(hdr):])
		case "mdat":
			s.hasMdat = true
		}
	}

	if !fragmented {
		return false, s.spoolRest(nil)
	}
	return true, s.flush()
}

// readBody passes a box, header included, to add. A size below 0 means that the
// box runs to the end of the file.
func (s *fragmentStream) readBody(hdr []byte, size int64, add func([]byte) error) error {
	if err := add(hdr); err != nil {
		return err
	}
	buf := copyBufPool.Get().([]byte)
	defer copyBufPool.Put(buf)

	for left := size - int64(len(hdr)); size < 0 || left > 0; {
		b := buf
		if size >= 0 && left < int64(len(b)) {
			b = b[:left]
		}
		n, err := s.src.Read(b)
		left -= int64(n)
		if n > 0 {
			if err := add(b[:n]); err != nil {
				return err
			}
		}
		if err == io.EOF {
			if size < 0 || left == 0 {
				return nil
			}
			return fmt.Errorf("file is truncated: %w", io.ErrUnexpectedEOF)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// spoolRest writes everything read so far, and the rest of the file, to workPath.
func (s *fragmentStream) spoolRest(hdr []byte) error {
	return saveStream(io.MultiReader(bytes.NewReader(s.init), bytes.NewReader(hdr), s.src), s.workPath)
}

// flush decrypts the batch and appends it to the output.
func (s *fragmentStream) flush() error {
	n := int64(s.batch.Len())
	if n == 0 {
		return nil
	}

	if s.hasMoof {
		if err := s.decryptBatch(); err != nil {
			return err
		}
	} else if _, err := s.out.Write(s.batch.Bytes()); err != nil { // e.g. a trailing mfra
		return err
	}

	s.batchAt += n
	s.batch.Reset()
	s.hasMoof, s.hasMdat, s.absBase = false, false, false
	return nil
}

func (s *fragmentStream) decryptBatch() error {
	// The work file is the init segment followed by the batch.
	f, err := os.Create(s.workPath)
	if err != nil {
		return err
	}
	defer f.Close()

	if _, err := f.Write(s.init); err != nil {
		return err
	}
	at := int64(len(s.init))
	if gap := s.batchAt - at; s.absBase && gap > 0 {
		// Keep the batch where it was in the file, behind an empty box that is
		// a hole on most file systems.
		if _, err := f.Write(freeBoxHeader(gap)); err != nil {
			return err
		}
		at = s.batchAt
		if _, err := f.Seek(at, io.SeekStart); err != nil {
			return err
		}
	}
	if _, err := f.Write(s.batch.Bytes()); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}

	if err := s.fx.decryptInPlace(s.workPath); err != nil {
		return err
	}

	f, err = os.Open(s.workPath)
	if err != nil {
		return err
	}
	defer f.Close()

	if !s.wrote {
		if _, err := io.CopyN(s.out, f, int64(len(s.init))); err != nil {
			return err
		}
		s.wrote = true
	}
	if _, err := f.Seek(at, io.SeekStart); err != nil {
		return err
	}
	_, err = io.CopyN(s.out, f, int64(s.batch.Len()))
	return err
}

// readBoxHeader returns the raw header, the type and the total size of the next
// MP4 box. The size is -1 if the box runs to the end of the file.
func readBoxHeader(r io.Reader) (hdr []byte, typ string, size int64, err error) {
	hdr = make([]byte, 8, 16)
	if n, err := io.ReadFull(r, hdr); err != nil {
		return hdr[:n], "", 0, err
	}
	typ = string(hdr[4:8])

	switch n := binary.BigEndian.Uint32(hdr); n {
	case 0:
		return hdr, typ, -1, nil
	case 1:
		hdr = hdr[:16]
		if n, err := io.ReadFull(r, hdr[8:]); err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return hdr[:8+n], typ, 0, err
		}
		size = int64(binary.BigEndian.Uint64(hdr[8:]))
	default:
		size = int64(n)
	}
	if size < int64(len(hdr)) && isLeadingBox(typ) {
		return hdr, typ, size, fmt.Errorf("invalid size %d for box %q", size, typ)
	}
	return hdr, typ, size, nil
}

// isLeadingBox reports whether an MP4 file can start with this box.
func isLeadingBox(typ string) bool {
	switch typ {
	case "ftyp", "styp", "sidx", "moov", "moof", "free", "skip":
		return true
	}
	return false
}

// usesAbsoluteOffsets reports whether a track fragment in a moof payload has an
// explicit base data offset, which counts from the start of the file.
func usesAbsoluteOffsets(moof []byte) bool {
	found := false
	eachBox(moof, func(typ string, traf []byte) {
		if typ != "traf" {
			return
		}
		eachBox(traf, func(typ string, tfhd []byte) {
			if typ == "tfhd" && len(tfhd) >= 4 && tfhd[3]&1 != 0 {
				found = true
			}
		})
	})
	return found
}

func eachBox(b []byte, fn func(typ string, payload []byte)) {
	for len(b) >= 8 {
		size := uint64(binary.BigEndian.Uint32(b))
		if size < 8 || size > uint64(len(b)) {
			return
		}
		fn(string(b[4:8]), b[8:size])
		b = b[size:]
	}
}

// freeBoxHeader returns the header of an empty box that is size bytes long.
func freeBoxHeader(size int64) []byte {
	if size <= 1<<32-1 {
		return append(binary.BigEndian.AppendUint32(nil, uint32(size)), "free"...)
	}
	b := append(binary.BigEndian.AppendUint32(nil, 1), "free"...)
	return binary.BigEndian.AppendUint64(b, uint64(size))
}
