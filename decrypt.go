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
	"strings"
	"sync"
	"sync/atomic"
)

// A real init segment is far smaller. This only guards against bad input.
const maxInitSize = 64 << 20

// Fragments are grouped up to this size, so that files made of many tiny
// fragments don't need one job for each.
var minDecryptBatch = 8 << 20

// The key is checked in the first batch. As it may change later on, Flux takes a
// quick look at the last batch too, and at one of this many in between.
const keyCheckInterval = 8

// joinParts downloads parts in parallel and puts them together in order as they
// arrive, decrypted if there are keys. The result appears at finalPath only once
// it is complete.
func (d *Download) joinParts(ctx context.Context, parts []part, tmpDir, finalPath string) error {
	runCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Start Flux first: if it's missing, say so before downloading anything.
	var pool *fluxPool
	if len(d.Keys) > 0 {
		var err error
		if pool, err = newFluxPool(runCtx, d.Keys, tmpDir, d.SkipKeyCheck); err != nil {
			return err
		}
		defer pool.close()
		defer cancel()
	}

	ready := make([]chan struct{}, len(parts))
	for i := range ready {
		ready[i] = make(chan struct{})
	}

	var fetchIndex func(at int64) ([]byte, int64)
	if d.info.Rangeable && len(d.segments) == 0 {
		fetchIndex = func(at int64) ([]byte, int64) { return d.fetchIndex(runCtx, at) }
	}

	outPath := filepath.Join(tmpDir, "decrypted.mp4")
	outC := make(chan error, 1)
	go func() {
		src := &partsReader{ctx: runCtx, parts: parts, ready: ready}
		defer src.Close()
		var err error
		if pool == nil {
			err = saveStream(src, outPath)
		} else {
			s := &fragmentStream{src: src, pool: pool, cancel: cancel, done: &d.decrypted, fetchIndex: fetchIndex}
			if err = s.decrypt(filepath.Join(tmpDir, "whole.mp4"), outPath); err != nil {
				err = fmt.Errorf("decrypt: %w", err)
				if len(d.segments) > 0 {
					err = fmt.Errorf("%s (first of %d parts): %w", d.segments[0].URL, len(d.segments), err)
				}
			}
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

// decrypt reads an encrypted file from s.src and writes the decrypted one to
// outPath.
//
// An MP4 is decrypted piece by piece while it is being read. If it is fragmented,
// it comes out with the same size and layout, so its segment index stays valid. Any
// other file can only be decrypted once all of it is there, at wholePath.
func (s *fragmentStream) decrypt(wholePath, outPath string) error {
	out, err := os.Create(outPath)
	if err != nil {
		return err
	}
	defer out.Close()
	s.out, s.wholePath, s.batch = out, wholePath, newBatch()

	head := make([]byte, sniffSize)
	n, err := io.ReadFull(s.src, head)
	if err != nil && err != io.EOF && err != io.ErrUnexpectedEOF {
		return err
	}
	head = head[:n]
	s.src = io.MultiReader(bytes.NewReader(head), s.src)
	if isSubtitles(head) { // there is nothing to decrypt
		if _, err := io.Copy(out, s.src); err != nil {
			return err
		}
		return out.Close()
	}
	if err := notEncrypted(head); err != nil {
		return err
	}

	decrypted, err := s.run()
	// A failed job stops everything else, so its error is the one that matters.
	s.jobs.Wait()
	if jobErr := s.failed(); jobErr != nil {
		return jobErr
	}
	if err != nil {
		return err
	}
	if err := out.Close(); err != nil {
		return err
	}
	if decrypted {
		return nil
	}

	w, err := s.pool.get()
	if err != nil {
		return err
	}
	defer s.pool.put(w)
	// Flux doesn't tell how far it is, but its output grows along the way.
	defer watchSize(outPath, s.done)()
	if err := w.decryptFile(wholePath, outPath, s.pool.check(fullCheck)); err != nil {
		if strings.Contains(err.Error(), "unknown input container") {
			err = fmt.Errorf("this isn't an MP4 file, or all of it is encrypted, not only the media. It starts with %s (%w)", start(string(head)), err)
		}
		return err
	}
	return nil
}

// start runs a job once there is a free Flux daemon for it. If the job fails, the
// error is returned by failed from then on.
func (s *fragmentStream) start(job func(w *fluxWorker) error) error {
	if err := s.failed(); err != nil {
		return err
	}
	w, err := s.pool.get()
	if err != nil {
		return err
	}
	s.jobs.Add(1)
	go func() {
		defer s.jobs.Done()
		defer s.pool.put(w)
		if err := job(w); err != nil {
			s.mu.Lock()
			if s.err == nil {
				s.err = err
			}
			s.mu.Unlock()
			s.cancel()
		}
	}()
	return nil
}

func (s *fragmentStream) failed() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// batchPool reuses the buffers for batches, as each job needs its own.
var batchPool = sync.Pool{New: func() any { return new(bytes.Buffer) }}

func newBatch() *bytes.Buffer {
	b := batchPool.Get().(*bytes.Buffer)
	b.Reset()
	return b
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
	src    io.Reader
	pool   *fluxPool
	cancel context.CancelFunc // stops src, after a job has failed
	done   *uint64            // counts the decrypted bytes

	// fetchIndex gets the moov box that starts at or after a position in the file
	// ahead of time. It is nil if that isn't possible.
	fetchIndex func(at int64) ([]byte, int64)

	out       *os.File
	wholePath string

	jobs sync.WaitGroup
	mu   sync.Mutex
	err  error // of the first job that failed

	init    []byte // everything before the first fragment, still encrypted
	batch   *bytes.Buffer
	batchAt int64 // offset of the batch in the file
	moovAt  int   // where the moov box, which has the track info, is in init
	moovEnd int
	batches int  // that have been passed to Flux
	hasMoof bool // the batch holds at least one fragment
	hasMdat bool // the last fragment in the batch has its data
}

// run reports false if the file can't be decrypted piece by piece. All of it is then in
// wholePath, still encrypted.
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
			if err == nil && typ == "mdat" {
				st, err := s.newSampleStream(hdr, size)
				if err == nil {
					return true, st.run(hdr)
				}
				if err != errIndex {
					return false, err
				}
				logDebug("Decrypting once the file is complete", "reason", err)
			}
			if err != nil || typ == "mdat" || (len(s.init) == 0 && !isLeadingBox(typ)) {
				return false, s.spoolRest(hdr)
			}
			if typ != "moof" {
				start := len(s.init)
				if err := s.readBody(hdr, size, func(b []byte) error {
					if len(s.init)+len(b) > maxInitSize {
						return fmt.Errorf("init segment is larger than %d MiB", maxInitSize>>20)
					}
					s.init = append(s.init, b...)
					return nil
				}); err != nil {
					return false, err
				}
				if typ == "moov" {
					s.moovAt, s.moovEnd = start, len(s.init)
				}
				continue
			}
			if s.moovEnd == 0 {
				return false, errors.New("there is no init segment (moov) before the first fragment; in a list of parts, it goes first")
			}
			fragmented = true
			s.batchAt = int64(len(s.init))
		}

		// Anything but more media data starts something new, so what we have is
		// complete. An mfra box ends the file, and stays with the last batch.
		if typ != "mdat" && typ != "mfra" && s.hasMdat && s.batch.Len() >= minDecryptBatch {
			if err := s.flush(false); err != nil {
				return false, err
			}
		}

		if err := s.readBody(hdr, size, func(b []byte) error {
			s.batch.Write(b)
			return nil
		}); err != nil {
			return false, err
		}
		switch typ {
		case "moof":
			s.hasMoof, s.hasMdat = true, false
		case "mdat":
			s.hasMdat = true
		}
	}

	if !fragmented {
		return false, s.spoolRest(nil)
	}
	return true, s.flush(true)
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

// spoolRest writes everything read so far, and the rest of the file, to wholePath.
func (s *fragmentStream) spoolRest(hdr []byte) error {
	return saveStream(io.MultiReader(bytes.NewReader(s.init), bytes.NewReader(hdr), s.src), s.wholePath)
}

// flush decrypts the batch and writes it to its place in the output.
func (s *fragmentStream) flush(last bool) error {
	batch, at := s.batch, s.batchAt
	if batch.Len() == 0 {
		return nil
	}
	encrypted := s.hasMoof
	s.batch = newBatch()
	s.batchAt += int64(batch.Len())
	s.hasMoof, s.hasMdat = false, false

	if !encrypted { // e.g. a trailing mfra
		return s.write(batch, at)
	}

	first := s.batches == 0
	check := noCheck
	if first {
		check = fullCheck
	} else if last || s.batches%keyCheckInterval == 0 {
		check = quickCheck
	}
	check = s.pool.check(check)
	s.batches++
	if err := s.start(func(w *fluxWorker) error { return s.decryptBatch(w, batch, at, first, check) }); err != nil {
		return err
	}
	if first { // don't go on with a wrong key
		s.jobs.Wait()
	}
	return s.failed()
}

// write writes a batch that is clear.
func (s *fragmentStream) write(batch *bytes.Buffer, at int64) error {
	n, err := s.out.WriteAt(batch.Bytes(), at)
	atomic.AddUint64(s.done, uint64(n))
	batchPool.Put(batch)
	return err
}

// decryptBatch decrypts whole fragments that are at a position in the file. The
// first batch also brings the clear init segment.
func (s *fragmentStream) decryptBatch(w *fluxWorker, batch *bytes.Buffer, at int64, first bool, check keyCheck) error {
	// The work file is the init segment followed by the batch.
	by := int64(len(s.init)) - at
	shiftOffsets(batch.Bytes(), by)
	if err := writeFile(w.workPath, s.init, batch.Bytes()); err != nil {
		return err
	}
	if err := w.decryptInPlace(w.workPath, check); err != nil {
		return err
	}
	if first {
		init := make([]byte, len(s.init))
		if err := readFileAt(w.workPath, init, 0); err != nil {
			return err
		}
		if _, err := s.out.WriteAt(init, 0); err != nil {
			return err
		}
		atomic.AddUint64(s.done, uint64(len(init)))
	}
	if err := readFileAt(w.workPath, batch.Bytes(), int64(len(s.init))); err != nil {
		return err
	}
	shiftOffsets(batch.Bytes(), -by)
	return s.write(batch, at)
}

// writeFile makes a file that consists of the parts. An existing one is written
// over rather than emptied first, which saves the system from freeing the space and
// allocating it again.
func writeFile(path string, parts ...[]byte) error {
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE, 0o666)
	if err != nil {
		return err
	}
	defer f.Close()
	size := int64(0)
	for _, b := range parts {
		n, err := f.Write(b)
		if err != nil {
			return err
		}
		size += int64(n)
	}
	if err := f.Truncate(size); err != nil {
		return err
	}
	return f.Close()
}

// readFileAt fills b from a position in the file on.
func readFileAt(path string, b []byte, at int64) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = io.ReadFull(io.NewSectionReader(f, at, int64(len(b))), b)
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

// shiftOffsets adjusts fragments for being moved by a number of bytes. Most count
// offsets from their own start, but some from the start of the file.
func shiftOffsets(b []byte, by int64) {
	if by == 0 {
		return
	}
	eachBox(b, func(typ string, moof []byte) {
		if typ != "moof" {
			return
		}
		eachBox(moof, func(typ string, traf []byte) {
			if typ != "traf" {
				return
			}
			eachBox(traf, func(typ string, tfhd []byte) {
				// Flags, track ID, and the base data offset if flag 1 is set.
				if typ == "tfhd" && len(tfhd) >= 16 && tfhd[3]&1 != 0 {
					base := binary.BigEndian.Uint64(tfhd[8:])
					binary.BigEndian.PutUint64(tfhd[8:], base+uint64(by))
				}
			})
		})
	})
}

// eachBox calls fn for each box in b, up to the first one that is cut off. It
// returns what is left.
func eachBox(b []byte, fn func(typ string, payload []byte)) (rest []byte) {
	for len(b) >= 8 {
		start, size := uint64(8), uint64(binary.BigEndian.Uint32(b))
		switch {
		case size == 0:
			size = uint64(len(b))
		case size == 1 && len(b) >= 16:
			start, size = 16, binary.BigEndian.Uint64(b[8:])
		}
		if size < start || size > uint64(len(b)) {
			return b
		}
		fn(string(b[4:8]), b[start:size])
		b = b[size:]
	}
	return b
}
