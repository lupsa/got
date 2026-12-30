package got

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"sort"
	"sync/atomic"
)

// An MP4 file that isn't fragmented has one index (moov) for all of its media.
// Flux only decrypts such a file as a whole. To do it while the file is still
// downloading, the media is passed to Flux a few MiB at a time, each as a fragment
// that is made from what the index says about it.

// errIndex means that this doesn't work for a file. Flux can still decrypt all of
// it afterwards.
var errIndex = errors.New("unsupported index")

const (
	// Longer runs of samples are split.
	maxPieceSize = 4 << 20

	// Ten days at 60 per second. This only guards against bad input.
	maxSamples = 50_000_000
)

// mp4Index is what the index of a file says about its encrypted tracks.
type mp4Index struct {
	init   []byte  // for Flux: describes the tracks, but none of their samples
	pieces []piece // in the order of the file
}

// piece is a run of samples of one track without a gap.
type piece struct {
	at, size int64
	track    *sampleTrack
	first, n int // samples
}

type sampleTrack struct {
	id        uint32
	fixedSize uint32 // of every sample, or 0
	sizes     []byte // of each sample, if fixedSize is 0
	count     int
	senc      []byte   // how each sample is encrypted
	sencAt    []uint32 // where each sample starts in senc, and where the last ends
	stss      []byte   // the numbers of the samples to start playing from, or nil for all
	checked   bool     // Flux has found the key to be right
}

// syncSample reports whether decoding can start with sample i.
func (t *sampleTrack) syncSample(i int) bool {
	if t.stss == nil {
		return true
	}
	number := func(k int) uint32 { return binary.BigEndian.Uint32(t.stss[4*k:]) }
	n := len(t.stss) / 4
	k := sort.Search(n, func(k int) bool { return number(k) > uint32(i) })
	return k < n && number(k) == uint32(i)+1
}

func (t *sampleTrack) size(i int) uint32 {
	if t.fixedSize > 0 {
		return t.fixedSize
	}
	return binary.BigEndian.Uint32(t.sizes[4*i:])
}

type mp4Box struct {
	typ  string
	body []byte
}

func mp4Boxes(b []byte) ([]mp4Box, error) {
	var boxes []mp4Box
	rest := eachBox(b, func(typ string, body []byte) { boxes = append(boxes, mp4Box{typ, body}) })
	if len(rest) > 0 {
		return nil, errIndex
	}
	return boxes, nil
}

func makeBox(typ string, body ...[]byte) []byte {
	n := 8
	for _, b := range body {
		n += len(b)
	}
	out := make([]byte, 0, n)
	out = append(binary.BigEndian.AppendUint32(out, uint32(n)), typ...)
	for _, b := range body {
		out = append(out, b...)
	}
	return out
}

func uint32s(n ...uint32) []byte {
	b := make([]byte, 0, 4*len(n))
	for _, v := range n {
		b = binary.BigEndian.AppendUint32(b, v)
	}
	return b
}

// rewriteBoxes copies the boxes in b. Those reached by path go through fn, which
// returns the new box, or nil to leave it out.
func rewriteBoxes(b []byte, path []string, fn func(b mp4Box) ([]byte, error)) ([]byte, error) {
	boxes, err := mp4Boxes(b)
	if err != nil {
		return nil, err
	}
	var out []byte
	for _, box := range boxes {
		var next []byte
		switch {
		case len(path) == 0:
			next, err = fn(box)
		case box.typ == path[0]:
			if next, err = rewriteBoxes(box.body, path[1:], fn); err == nil {
				next = makeBox(box.typ, next)
			}
		default:
			next = makeBox(box.typ, box.body)
		}
		if err != nil {
			return nil, err
		}
		out = append(out, next...)
	}
	return out, nil
}

var sampleTablePath = []string{"trak", "mdia", "minf", "stbl"}

// findBox returns the body of the first box at path.
func findBox(b []byte, path ...string) []byte {
	for _, typ := range path {
		var found []byte
		eachBox(b, func(t string, body []byte) {
			if t == typ && found == nil {
				found = body
			}
		})
		if b = found; b == nil {
			return nil
		}
	}
	return b
}

// sampleEntry splits the only entry of an encrypted track's stsd into its fixed
// fields and the boxes that follow. ok is false if the track isn't encrypted.
func sampleEntry(stsd []byte) (fixed []byte, boxes []mp4Box, ok bool, err error) {
	if len(stsd) < 8 {
		return nil, nil, false, errIndex
	}
	entries, err := mp4Boxes(stsd[8:])
	if err != nil {
		return nil, nil, false, err
	}
	encrypted := false
	for _, e := range entries {
		encrypted = encrypted || len(e.typ) == 4 && e.typ[:3] == "enc"
	}
	if !encrypted {
		return nil, nil, false, nil
	}

	body, n := entries[0].body, 0
	switch {
	case len(entries) != 1:
	case entries[0].typ == "encv":
		n = 78
	case entries[0].typ == "enca" && len(body) >= 10 && binary.BigEndian.Uint16(body[8:]) == 0:
		n = 28
	}
	if n == 0 || len(body) < n {
		return nil, nil, false, errIndex
	}
	boxes, err = mp4Boxes(body[n:])
	return body[:n], boxes, true, err
}

// parseIndex reads the body of a moov box.
func parseIndex(moov []byte) (*mp4Index, error) {
	boxes, err := mp4Boxes(moov)
	if err != nil {
		return nil, err
	}

	idx := &mp4Index{}
	var init, trex []byte
	for _, b := range boxes {
		switch b.typ {
		case "mvhd":
			init = append(init, makeBox(b.typ, b.body)...)
		case "mvex":
			return nil, errIndex // it is fragmented after all
		case "trak":
			t, duration, err := idx.addTrack(b.body)
			if err != nil {
				return nil, err
			}
			if t == nil {
				continue
			}
			trak, err := rewriteBoxes(b.body, sampleTablePath[1:], func(b mp4Box) ([]byte, error) {
				switch b.typ {
				case "stsd":
					return makeBox(b.typ, b.body), nil
				case "stts", "stsc", "stco", "co64":
					return makeBox(b.typ, uint32s(0, 0)), nil
				case "stsz":
					return makeBox(b.typ, uint32s(0, 0, 0)), nil
				}
				return nil, nil
			})
			if err != nil {
				return nil, err
			}
			init = append(init, makeBox(b.typ, trak)...)
			trex = append(trex, makeBox("trex", uint32s(0, t.id, 1, duration, 0, 0))...)
		}
	}
	if len(idx.pieces) == 0 {
		return nil, errIndex
	}
	idx.init = append(makeBox("ftyp", []byte("isom\x00\x00\x02\x00isomiso6")), makeBox("moov", init, makeBox("mvex", trex))...)

	sort.SliceStable(idx.pieces, func(i, j int) bool { return idx.pieces[i].at < idx.pieces[j].at })
	for i := 1; i < len(idx.pieces); i++ {
		if p := idx.pieces[i-1]; p.at+p.size > idx.pieces[i].at {
			return nil, errIndex
		}
	}
	return idx, nil
}

// addTrack adds the pieces of an encrypted track, and returns the track and the
// duration of its first sample. For others, it returns nil.
func (idx *mp4Index) addTrack(trak []byte) (*sampleTrack, uint32, error) {
	stbl := findBox(trak, sampleTablePath[1:]...)
	_, entry, encrypted, err := sampleEntry(findBox(stbl, "stsd"))
	if err != nil || !encrypted {
		return nil, 0, err
	}

	var ivSize int
	for _, b := range entry {
		if b.typ == "sinf" {
			tenc := findBox(b.body, "schi", "tenc")
			if len(tenc) < 24 || tenc[6] != 1 {
				return nil, 0, errIndex
			}
			ivSize = int(tenc[7])
		}
	}

	t := &sampleTrack{}
	tkhd := findBox(trak, "tkhd")
	switch {
	case len(tkhd) >= 16 && tkhd[0] == 0:
		t.id = binary.BigEndian.Uint32(tkhd[12:])
	case len(tkhd) >= 24 && tkhd[0] == 1:
		t.id = binary.BigEndian.Uint32(tkhd[20:])
	default:
		return nil, 0, errIndex
	}

	stsz := findBox(stbl, "stsz")
	if len(stsz) < 12 {
		return nil, 0, errIndex
	}
	count := binary.BigEndian.Uint32(stsz[8:])
	t.fixedSize, t.sizes, t.count = binary.BigEndian.Uint32(stsz[4:]), stsz[12:], int(count)
	if count > maxSamples || t.fixedSize == 0 && len(t.sizes) < 4*t.count {
		return nil, 0, errIndex
	}
	if err := t.readSenc(findBox(stbl, "senc"), ivSize); err != nil {
		return nil, 0, err
	}

	if stss := findBox(stbl, "stss"); len(stss) >= 8 {
		n := int(binary.BigEndian.Uint32(stss[4:]))
		if n > len(stss[8:])/4 {
			return nil, 0, errIndex
		}
		t.stss = stss[8 : 8+4*n : 8+4*n]
	}

	// Samples may switch to another key, or not be encrypted. Leave that to Flux.
	seig := false
	eachBox(stbl, func(typ string, body []byte) {
		if typ == "sgpd" && len(body) >= 8 && string(body[4:8]) == "seig" {
			seig = true
		}
	})
	if seig {
		return nil, 0, errIndex
	}

	var duration uint32
	if stts := findBox(stbl, "stts"); len(stts) >= 16 {
		duration = binary.BigEndian.Uint32(stts[12:])
	}
	return t, duration, idx.addPieces(t, stbl)
}

// readSenc finds the entry of each sample.
func (t *sampleTrack) readSenc(senc []byte, ivSize int) error {
	if len(senc) < 8 || int(binary.BigEndian.Uint32(senc[4:])) != t.count || senc[3]&1 != 0 {
		return errIndex
	}
	// Each entry must take up some space, or the count could be anything.
	if senc[3]&2 == 0 && ivSize == 0 || t.count > len(senc) {
		return errIndex
	}
	t.senc = senc
	t.sencAt = make([]uint32, 0, t.count+1)
	at := 8
	for i := 0; i < t.count; i++ {
		t.sencAt = append(t.sencAt, uint32(at))
		at += ivSize
		if senc[3]&2 != 0 { // parts of the sample are clear
			if at+2 > len(senc) {
				return errIndex
			}
			at += 2 + 6*int(binary.BigEndian.Uint16(senc[at:]))
		}
		if at > len(senc) {
			return errIndex
		}
	}
	t.sencAt = append(t.sencAt, uint32(at))
	return nil
}

// addPieces works out where the samples of a track are in the file.
func (idx *mp4Index) addPieces(t *sampleTrack, stbl []byte) error {
	stsc := findBox(stbl, "stsc")
	offsets, width := findBox(stbl, "stco"), 4
	if offsets == nil {
		offsets, width = findBox(stbl, "co64"), 8
	}
	if len(stsc) < 8 || len(offsets) < 8 {
		return errIndex
	}
	runs, chunks := int(binary.BigEndian.Uint32(stsc[4:])), int(binary.BigEndian.Uint32(offsets[4:]))
	stsc, offsets = stsc[8:], offsets[8:]
	if len(stsc)/12 < runs || len(offsets)/width < chunks {
		return errIndex
	}

	sample, run, perChunk := 0, 0, 0
	for c := 0; c < chunks; c++ {
		// Each entry says how many samples there are per chunk from a chunk on.
		for run < runs && int(binary.BigEndian.Uint32(stsc[12*run:])) <= c+1 {
			perChunk = int(binary.BigEndian.Uint32(stsc[12*run+4:]))
			if binary.BigEndian.Uint32(stsc[12*run+8:]) != 1 {
				return errIndex
			}
			run++
		}
		if perChunk > t.count-sample {
			return errIndex
		}

		var at int64
		if width == 4 {
			at = int64(binary.BigEndian.Uint32(offsets[4*c:]))
		} else {
			at = int64(binary.BigEndian.Uint64(offsets[8*c:]))
		}
		for end := sample + perChunk; sample < end; {
			p := piece{at: at, track: t, first: sample}
			for sample < end && (p.n == 0 || p.size < maxPieceSize) {
				p.size += int64(t.size(sample))
				p.n++
				sample++
			}
			if at += p.size; at < p.at || p.size > maxInitSize {
				return errIndex
			}
			idx.pieces = append(idx.pieces, p)
		}
	}
	if sample != t.count {
		return errIndex
	}
	return nil
}

// placed is a piece in a batch.
type placed struct {
	piece
	offset int // in the batch
}

// makeFragment returns a moof box for the pieces, and the header of an mdat box
// for the batch, which is size bytes long.
func makeFragment(pieces []placed, size int) []byte {
	var tracks []*sampleTrack
	byTrack := map[*sampleTrack][]placed{}
	for _, p := range pieces {
		if byTrack[p.track] == nil {
			tracks = append(tracks, p.track)
		}
		byTrack[p.track] = append(byTrack[p.track], p)
	}

	// The offsets in it count from its own start, so build it again once its size is
	// known.
	build := func(moofSize int) []byte {
		body := makeBox("mfhd", uint32s(0, 1))
		for _, t := range tracks {
			traf := makeBox("tfhd", uint32s(0x020000, t.id)) // offsets count from the moof
			var senc []byte
			samples := 0
			for _, p := range byTrack[t] {
				// The offset is given, and the size and flags of each sample.
				trun := uint32s(0x000601, uint32(p.n), uint32(moofSize+8+p.offset))
				for i := p.first; i < p.first+p.n; i++ {
					flags := uint32(0x01010000) // depends on others
					if t.syncSample(i) {
						flags = 0x02000000
					}
					trun = append(trun, uint32s(t.size(i), flags)...)
				}
				traf = append(traf, makeBox("trun", trun)...)
				senc = append(senc, t.senc[t.sencAt[p.first]:t.sencAt[p.first+p.n]]...)
				samples += p.n
			}
			traf = append(traf, makeBox("senc", t.senc[:4], uint32s(uint32(samples)), senc)...)
			body = append(body, makeBox("traf", traf)...)
		}
		return makeBox("moof", body)
	}
	moof := build(len(build(0)))
	return append(append(moof, uint32s(uint32(8+size))...), "mdat"...)
}

// clearIndex returns the moov box for the decrypted file, given the body of the
// original. All media, which must be between from and to, moves by a number of
// bytes that depends on the size of the new box.
func clearIndex(moov []byte, from, to int64, move func(size int) int64) ([]byte, error) {
	build := func(by int64) ([]byte, error) {
		out, err := rewriteBoxes(moov, sampleTablePath, func(b mp4Box) ([]byte, error) {
			switch b.typ {
			case "senc", "saiz", "saio":
				return nil, nil
			case "stsd":
				return clearSampleEntry(b.body)
			case "stco", "co64":
				return moveChunks(b, from, to, by)
			}
			return makeBox(b.typ, b.body), nil
		})
		if err != nil {
			return nil, err
		}
		out, err = rewriteBoxes(out, nil, func(b mp4Box) ([]byte, error) {
			if b.typ == "pssh" {
				return nil, nil
			}
			return makeBox(b.typ, b.body), nil
		})
		return makeBox("moov", out), err
	}

	out, err := build(0)
	if err != nil {
		return nil, err
	}
	return build(move(len(out)))
}

// clearSampleEntry returns the stsd box without a trace of the encryption.
func clearSampleEntry(stsd []byte) ([]byte, error) {
	fixed, boxes, encrypted, err := sampleEntry(stsd)
	if err != nil {
		return nil, err
	}
	if !encrypted {
		return makeBox("stsd", stsd), nil
	}
	format, entry := "", append([]byte(nil), fixed...)
	for _, b := range boxes {
		if b.typ != "sinf" {
			entry = append(entry, makeBox(b.typ, b.body)...)
		} else if frma := findBox(b.body, "frma"); len(frma) >= 4 {
			format = string(frma[:4])
		}
	}
	if format == "" {
		return nil, errIndex
	}
	return makeBox("stsd", stsd[:8], makeBox(format, entry)), nil
}

// moveChunks adds a number of bytes to all offsets in a stco or co64 box.
func moveChunks(b mp4Box, from, to, by int64) ([]byte, error) {
	width := 4
	if b.typ == "co64" {
		width = 8
	}
	if len(b.body) < 8 {
		return nil, errIndex
	}
	n := int(binary.BigEndian.Uint32(b.body[4:]))
	if (len(b.body)-8)/width < n {
		return nil, errIndex
	}
	out := makeBox(b.typ, b.body)
	for i := 0; i < n; i++ {
		v := out[16+width*i:]
		at := int64(binary.BigEndian.Uint32(v))
		if width == 8 {
			at = int64(binary.BigEndian.Uint64(v))
		}
		if at < from || at >= to {
			return nil, errIndex
		}
		at += by
		if width == 8 {
			binary.BigEndian.PutUint64(v, uint64(at))
		} else if at>>32 == 0 {
			binary.BigEndian.PutUint32(v, uint32(at))
		} else {
			return nil, errIndex
		}
	}
	return out, nil
}

// fetchIndex looks for the moov box at or after a position in the file. It returns
// nil if there is none.
func (d *Download) fetchIndex(ctx context.Context, at int64) (moov []byte, pos int64) {
	size := int64(d.info.Size)
	read := func(n int64) []byte {
		var b bytes.Buffer
		if err := d.transfer(ctx, d.URL, &Chunk{Start: uint64(at), End: uint64(at + n - 1)}, &b, nil); err != nil {
			return nil
		}
		return b.Bytes()
	}
	for boxes := 0; boxes < 16 && at >= 0 && size-at >= 8; boxes++ {
		hdr, typ, n, err := readBoxHeader(bytes.NewReader(read(min(16, size-at))))
		if n < 0 {
			n = size - at
		}
		if err != nil || n < int64(len(hdr)) || n > size-at || typ == "moof" {
			return nil, 0
		}
		if typ == "moov" {
			if n > maxInitSize {
				return nil, 0
			}
			return read(n), at
		}
		at += n
	}
	return nil, 0
}

// sampleStream decrypts the media of a file that isn't fragmented.
type sampleStream struct {
	*fragmentStream
	idx *mp4Index

	head  []byte // all that comes before the media in the output
	pos   int64  // of src in the file
	skip  Range  // of the file, which isn't part of the output
	batch bytes.Buffer
	in    []placed // the encrypted pieces in batch
}

// newSampleStream prepares to decrypt the media after s.init, in an mdat box with
// this header and size.
func (s *fragmentStream) newSampleStream(hdr []byte, size int64) (*sampleStream, error) {
	// Which one of several keys is right can change along the way.
	if s.fx.sharedKID() {
		return nil, errIndex
	}

	st := &sampleStream{fragmentStream: s, pos: int64(len(s.init)), skip: Range{Start: -1, End: -1}}
	media := st.pos + int64(len(hdr))

	moov := findBox(s.init[s.moovAt:s.moovEnd], "moov")
	var err error
	if moov != nil {
		if st.idx, err = parseIndex(moov); err != nil {
			return nil, err
		}
		// The media moves up, as the new index is smaller.
		clear, err := clearIndex(moov, media, 1<<62, func(n int) int64 { return int64(n - (s.moovEnd - s.moovAt)) })
		if err != nil {
			return nil, err
		}
		st.head = append(append(append(st.head, s.init[:s.moovAt]...), clear...), s.init[s.moovEnd:]...)
	} else {
		// It is behind the media, and moves to the front. This way, players can start
		// before they have all of the file.
		if s.fetchIndex == nil || size < 0 {
			return nil, errIndex
		}
		box, pos := s.fetchIndex(st.pos + size)
		if moov = findBox(box, "moov"); moov == nil {
			return nil, errIndex
		}
		if st.idx, err = parseIndex(moov); err != nil {
			return nil, err
		}
		clear, err := clearIndex(moov, media, pos, func(n int) int64 { return int64(n) })
		if err != nil {
			return nil, err
		}
		st.head = append(append(st.head, s.init...), clear...)
		st.skip = Range{Start: pos, End: pos + int64(len(box)) - 1}
	}
	last := st.idx.pieces[len(st.idx.pieces)-1]
	if st.idx.pieces[0].at < media || st.skip.Start >= 0 && last.at+last.size > st.skip.Start {
		return nil, errIndex
	}
	return st, nil
}

// run writes the decrypted file to s.out.
func (s *sampleStream) run(hdr []byte) error {
	if _, err := s.out.Write(s.head); err != nil {
		return err
	}
	atomic.AddUint64(s.done, uint64(s.pos))
	s.batch.Write(hdr)
	s.pos += int64(len(hdr))

	for _, p := range s.idx.pieces {
		if err := s.copy(p.at - s.pos); err != nil {
			return err
		}
		s.in = append(s.in, placed{p, s.batch.Len()})
		if err := s.read(p.size); err != nil {
			return err
		}
		if s.batch.Len() >= minDecryptBatch {
			if err := s.flush(); err != nil {
				return err
			}
		}
	}

	// What follows the media.
	if s.skip.Start >= 0 {
		if err := s.copy(s.skip.Start - s.pos); err != nil {
			return err
		}
		n, err := io.CopyN(io.Discard, s.src, s.skip.End-s.skip.Start+1)
		if err != nil {
			return truncated(err)
		}
		atomic.AddUint64(s.done, uint64(n))
	}
	if err := s.flush(); err != nil {
		return err
	}
	n, err := io.Copy(s.out, s.src)
	atomic.AddUint64(s.done, uint64(n))
	return err
}

// copy takes over n bytes that aren't encrypted.
func (s *sampleStream) copy(n int64) error {
	for n > 0 {
		if s.batch.Len() >= minDecryptBatch {
			if err := s.flush(); err != nil {
				return err
			}
		}
		step := min(n, 1<<20)
		if err := s.read(step); err != nil {
			return err
		}
		n -= step
	}
	return nil
}

func (s *sampleStream) read(n int64) error {
	m, err := io.CopyN(&s.batch, s.src, n)
	s.pos += m
	return truncated(err)
}

func truncated(err error) error {
	if err == io.EOF {
		return fmt.Errorf("file is truncated: %w", io.ErrUnexpectedEOF)
	}
	return err
}

// flush decrypts the batch and appends it to the output.
func (s *sampleStream) flush() error {
	if len(s.in) > 0 {
		fragment := makeFragment(s.in, s.batch.Len())
		if err := writeFile(s.workPath, s.idx.init, fragment, s.batch.Bytes()); err != nil {
			return err
		}
		// A track has one key. Checking it again later could fail, as there may be no
		// sample to start decoding from.
		checked := true
		for _, p := range s.in {
			checked = checked && p.track.checked
		}
		if err := s.fx.decryptPiece(s.workPath, checked); err != nil {
			return err
		}
		for _, p := range s.in {
			p.track.checked = true
		}

		f, err := os.Open(s.workPath)
		if err != nil {
			return err
		}
		defer f.Close()
		media := io.NewSectionReader(f, int64(len(s.idx.init)+len(fragment)), int64(s.batch.Len()))
		if _, err := io.ReadFull(media, s.batch.Bytes()); err != nil {
			return err
		}
	}
	if _, err := s.out.Write(s.batch.Bytes()); err != nil {
		return err
	}
	atomic.AddUint64(s.done, uint64(s.batch.Len()))
	s.batch.Reset()
	s.in = s.in[:0]
	return nil
}

func writeFile(path string, parts ...[]byte) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	for _, b := range parts {
		if _, err := f.Write(b); err != nil {
			return err
		}
	}
	return f.Close()
}
