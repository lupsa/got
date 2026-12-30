package got

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// xorSample is the cipher of the files below: the bytes that senc doesn't call
// clear are combined with the last byte of the sample's IV. So a sample only comes
// out right with its own IV and its own clear parts.
func xorSample(b, iv []byte, clear, protected int) {
	for i := clear; i < clear+protected; i++ {
		b[i] ^= iv[len(iv)-1]
	}
}

// fakeDecryptSamples does what Flux does with a fragmented file that has senc boxes.
func fakeDecryptSamples(b []byte, checkKey bool) error {
	u32 := func(b []byte) int { return int(binary.BigEndian.Uint32(b)) }
	at := 0
	eachBox(b, func(typ string, moof []byte) {
		start := at
		at += 8 + len(moof)
		if typ != "moof" {
			return
		}
		eachBox(moof, func(typ string, traf []byte) {
			if typ != "traf" {
				return
			}
			var samples [][]byte
			sync := false
			eachBox(traf, func(typ string, trun []byte) {
				if typ == "trun" {
					pos := start + u32(trun[8:])
					for i, n := 0, u32(trun[4:]); i < n; i++ {
						size := u32(trun[12+8*i:])
						sync = sync || trun[12+8*i+4]&2 != 0
						samples = append(samples, b[pos:pos+size])
						pos += size
					}
				}
			})
			if checkKey && !sync {
				panic("no sample to check the key with")
			}
			senc := findBox(traf, "senc")
			if u32(senc[4:]) != len(samples) {
				panic("senc and trun disagree")
			}
			e := senc[8:]
			for _, s := range samples {
				iv := e[:8]
				e = e[8:]
				if senc[3]&2 == 0 {
					xorSample(s, iv, 0, len(s))
					continue
				}
				n := int(binary.BigEndian.Uint16(e))
				e = e[2:]
				for ; n > 0; n-- {
					clear, protected := int(binary.BigEndian.Uint16(e)), u32(e[2:])
					xorSample(s, iv, clear, protected)
					s, e = s[clear+protected:], e[6:]
				}
			}
			if len(e) > 0 {
				panic("senc has entries left")
			}
		})
	})
	return nil
}

// indexedFile describes an MP4 file with a single index.
type indexedFile struct {
	samples    int // per track
	size       int // of a sample, about
	indexFirst bool
	wide       bool // 64-bit offsets and box sizes
	seig       bool
	noSenc     bool
}

// build returns the "encrypted" file and the samples of each track in the clear.
// Tracks 1 and 2 are encrypted, 3 isn't.
func (f indexedFile) build() (file []byte, tracks [][][]byte) {
	rnd := rand.New(rand.NewSource(1))
	const perChunk = 3
	var media []byte
	offsets := make([][]int, 3)
	sencs := make([][]byte, 3)
	tracks = make([][][]byte, 3)

	for i := 0; i < f.samples; i++ {
		for t := range tracks {
			if i%perChunk != 0 {
				continue
			}
			media = append(media, "gap"...)
			offsets[t] = append(offsets[t], len(media))
			for j := i; j < min(i+perChunk, f.samples); j++ {
				s := make([]byte, f.size/(t+1)+rnd.Intn(50))
				if t == 1 {
					s = s[:f.size/2] // all the same size
				}
				rnd.Read(s)
				tracks[t] = append(tracks[t], append([]byte(nil), s...))

				iv := binary.BigEndian.AppendUint64(nil, uint64(j*7+t+1))
				switch t {
				case 0: // two subsamples
					half := len(s) / 2
					sencs[t] = append(append(sencs[t], iv...), 0, 2)
					for k, part := range [][]byte{s[:half], s[half:]} {
						clear := 5 + k + j%9
						xorSample(part, iv, clear, len(part)-clear)
						sencs[t] = binary.BigEndian.AppendUint16(sencs[t], uint16(clear))
						sencs[t] = binary.BigEndian.AppendUint32(sencs[t], uint32(len(part)-clear))
					}
				case 1:
					xorSample(s, iv, 0, len(s))
					sencs[t] = append(sencs[t], iv...)
				}
				media = append(media, s...)
			}
		}
	}

	index := func(base int) []byte {
		moov := makeBox("mvhd", make([]byte, 100))
		for t := range tracks {
			fixed, typ, format := make([]byte, 28), "enca", "mp4a"
			if t == 0 {
				fixed, typ, format = make([]byte, 78), "encv", "avc1"
			}
			entry := append(fixed, makeBox("btrt", make([]byte, 12))...)
			if t < 2 {
				tenc := append([]byte{0, 0, 0, 0, 0, 0, 1, 8}, make([]byte, 16)...)
				entry = append(entry, makeBox("sinf", makeBox("frma", []byte(format)), makeBox("schi", makeBox("tenc", tenc)))...)
			} else {
				typ = format
			}

			stbl := makeBox("stsd", uint32s(0, 1), makeBox(typ, entry))
			stbl = append(stbl, makeBox("stts", uint32s(0, 1, uint32(f.samples), 1000))...)
			if t == 0 { // one in 40 can be decoded on its own
				stss := []uint32{0, uint32(f.samples+39) / 40}
				for i := 0; i < f.samples; i += 40 {
					stss = append(stss, uint32(i+1))
				}
				stbl = append(stbl, makeBox("stss", uint32s(stss...))...)
			}
			if chunks := len(offsets[t]); f.samples%perChunk == 0 {
				stbl = append(stbl, makeBox("stsc", uint32s(0, 1, 1, perChunk, 1))...)
			} else {
				stbl = append(stbl, makeBox("stsc", uint32s(0, 2, 1, perChunk, 1, uint32(chunks), uint32(f.samples%perChunk), 1))...)
			}
			sizes := uint32s(0, 0, uint32(f.samples))
			if t == 1 {
				sizes = uint32s(0, uint32(len(tracks[1][0])), uint32(f.samples))
			} else {
				for _, s := range tracks[t] {
					sizes = append(sizes, uint32s(uint32(len(s)))...)
				}
			}
			stbl = append(stbl, makeBox("stsz", sizes)...)
			table := uint32s(0, uint32(len(offsets[t])))
			for _, at := range offsets[t] {
				if f.wide {
					table = append(table, 0, 0, 0, 0)
				}
				table = append(table, uint32s(uint32(at+base))...)
			}
			if f.wide {
				stbl = append(stbl, makeBox("co64", table)...)
			} else {
				stbl = append(stbl, makeBox("stco", table)...)
			}
			if t < 2 && !f.noSenc {
				flags := uint32(0)
				if t == 0 {
					flags = 2
				}
				stbl = append(stbl, makeBox("senc", uint32s(flags, uint32(f.samples)), sencs[t])...)
				stbl = append(stbl, makeBox("saiz", make([]byte, 9))...)
				stbl = append(stbl, makeBox("saio", make([]byte, 12))...)
			}
			group := "roll"
			if f.seig {
				group = "seig"
			}
			stbl = append(stbl, makeBox("sgpd", make([]byte, 4), []byte(group), make([]byte, 8))...)

			moov = append(moov, makeBox("trak", makeBox("tkhd", uint32s(0, 0, 0, uint32(t+1))),
				makeBox("mdia", makeBox("mdhd", make([]byte, 24)), makeBox("minf", makeBox("stbl", stbl))))...)
		}
		return makeBox("moov", append(moov, makeBox("pssh", make([]byte, 20))...))
	}

	mdat := makeBox("mdat", media)
	header := 8
	if f.wide {
		header = 16
		mdat = append(append(uint32s(1), "mdat"...), binary.BigEndian.AppendUint64(nil, uint64(len(media)+16))...)
		mdat = append(mdat, media...)
	}
	file = append(makeBox("ftyp", []byte("isom\x00\x00\x02\x00")), makeBox("free", make([]byte, 3))...)
	tail := makeBox("free", []byte("the end"))
	if f.indexFirst {
		size := len(index(0))
		file = append(append(file, index(len(file)+size+header)...), mdat...)
	} else {
		file = append(append(file, mdat...), index(len(file)+header)...)
	}
	return append(file, tail...), tracks
}

// checkClear reads a file like those above again, without the code under test.
func checkClear(file []byte, want [][][]byte) error {
	for _, typ := range []string{"encv", "enca", "sinf", "senc", "saiz", "saio", "pssh"} {
		if bytes.Contains(file, []byte(typ)) {
			return fmt.Errorf("there is still a %s box", typ)
		}
	}
	boxes, err := mp4Boxes(file)
	if err != nil || string(boxes[len(boxes)-1].body) != "the end" {
		return errors.New("the boxes are broken")
	}
	moov, mdat := bytes.Index(file, []byte("moov")), bytes.Index(file, []byte("mdat"))
	if moov > mdat || bytes.Count(file, []byte("moov")) != 1 {
		return errors.New("the index isn't in front")
	}
	u32 := func(b []byte) int { return int(binary.BigEndian.Uint32(b)) }
	t := 0
	eachBox(findBox(file, "moov"), func(typ string, trak []byte) {
		if typ != "trak" || err != nil {
			return
		}
		stbl := findBox(trak, "mdia", "minf", "stbl")
		sizes, chunks, width := findBox(stbl, "stsz"), findBox(stbl, "stco"), 4
		if chunks == nil {
			chunks, width = findBox(stbl, "co64"), 8
		}
		for i, s := range want[t] {
			size := u32(sizes[4:])
			if size == 0 {
				size = u32(sizes[12+4*i:])
			}
			at := u32(chunks[8+width*(i/3)+width-4:])
			for j := i - i%3; j < i; j++ {
				at += len(want[t][j])
			}
			if size != len(s) || !bytes.Equal(file[at:at+size], s) {
				err = fmt.Errorf("track %d: sample %d is wrong", t+1, i)
				return
			}
		}
		t++
	})
	if err == nil && t != len(want) {
		err = fmt.Errorf("found %d tracks", t)
	}
	return err
}

func TestDecrypt_Indexed(t *testing.T) {
	useFakeFlux(t, "ok")
	for name, f := range map[string]indexedFile{
		"small":                    {samples: 10, size: 300, indexFirst: true},
		"small, index at the end":  {samples: 10, size: 300},
		"several batches":          {samples: 500, size: 8000, indexFirst: true},
		"several batches, at end":  {samples: 500, size: 8000},
		"64-bit":                   {samples: 200, size: 8000, wide: true},
		"64-bit, index in front":   {samples: 200, size: 8000, wide: true, indexFirst: true},
		"batches without keyframe": {samples: 100, size: 300_000},
	} {
		t.Run(name, func(t *testing.T) {
			enc, tracks := f.build()
			srv := contentServer(t, enc, nil)
			dl := &Download{URL: srv.URL, Keys: testKeys, Dest: filepath.Join(t.TempDir(), "out.mp4"), ChunkSize: 700_001}
			if _, _, err := doParts(t, dl); err != nil {
				t.Fatal(err)
			}
			got, err := os.ReadFile(dl.Dest)
			if err != nil {
				t.Fatal(err)
			}
			if bytes.HasPrefix(got, []byte("whole:")) {
				t.Fatal("it was decrypted as a whole")
			}
			if err := checkClear(got, tracks); err != nil {
				t.Error(err)
			}
			if dl.Decrypted() != uint64(len(enc)) {
				t.Errorf("counted %d decrypted bytes of %d", dl.Decrypted(), len(enc))
			}
			if e, _ := os.ReadDir(filepath.Dir(dl.Dest)); len(e) != 1 {
				t.Errorf("temp files were left behind: %v", e)
			}
		})
	}
}

func TestDecrypt_IndexedWhileDownloading(t *testing.T) {
	useFakeFlux(t, "ok")
	for name, first := range map[string]bool{"index in front": true, "index at the end": false} {
		t.Run(name, func(t *testing.T) {
			enc, tracks := indexedFile{samples: 300, size: 20_000, indexFirst: first}.build()
			var dl *Download
			var early uint64
			// The last chunk takes until most of the file is decrypted.
			srv := contentServer(t, enc, func(w http.ResponseWriter, r *http.Request) bool {
				if strings.HasPrefix(r.Header.Get("Range"), fmt.Sprintf("bytes=%d-", len(enc)/500_000*500_000)) {
					for i := 0; i < 1000 && dl.Decrypted() < uint64(len(enc)/2); i++ {
						time.Sleep(10 * time.Millisecond)
					}
					atomic.StoreUint64(&early, dl.Decrypted())
				}
				return true
			})
			dl = &Download{URL: srv.URL, Keys: testKeys, Dest: filepath.Join(t.TempDir(), "out.mp4"), ChunkSize: 500_000, Concurrency: 4}
			if err := New().Do(dl); err != nil {
				t.Fatal(err)
			}
			if early < uint64(len(enc)/2) {
				t.Errorf("only %d of %d bytes were decrypted before the last chunk", early, len(enc))
			}
			got, _ := os.ReadFile(dl.Dest)
			if err := checkClear(got, tracks); err != nil {
				t.Error(err)
			}
		})
	}
}

// What doesn't work piece by piece is left to Flux once the file is complete.
func TestDecrypt_IndexedAsAWhole(t *testing.T) {
	useFakeFlux(t, "ok")
	plain := indexedFile{samples: 50, size: 1000, indexFirst: true}
	seig, noSenc, atEnd := plain, plain, plain
	seig.seig, noSenc.noSenc, atEnd.indexFirst = true, true, false

	for name, tc := range map[string]struct {
		file   indexedFile
		ranges bool
	}{
		"key changes":                        {seig, true},
		"no senc":                            {noSenc, true},
		"index at the end without any range": {atEnd, false},
	} {
		t.Run(name, func(t *testing.T) {
			enc, _ := tc.file.build()
			url := fileServer(t, map[string][]byte{"/x": enc}, tc.ranges) + "/x"
			dl := &Download{URL: url, Keys: testKeys, Dest: filepath.Join(t.TempDir(), "out.mp4"), ChunkSize: 10_000}
			if err := New().Do(dl); err != nil {
				t.Fatal(err)
			}
			if got, _ := os.ReadFile(dl.Dest); !bytes.Equal(got, append([]byte("whole:"), enc...)) {
				t.Error("wrong content")
			}
		})
	}
}

func TestSharedKID(t *testing.T) {
	for want, keys := range map[bool][]string{true: {"AB-cd:1", "ef:2", "abCD:3"}, false: {"ab:1", "cd:1"}} {
		if got := (&flux{keys: keys}).sharedKID(); got != want {
			t.Errorf("%v: got %v", keys, got)
		}
	}
}

func TestDecrypt_IndexedTruncated(t *testing.T) {
	useFakeFlux(t, "ok")
	enc, _ := indexedFile{samples: 50, size: 1000, indexFirst: true}.build()
	srv := contentServer(t, enc[:len(enc)-20_000], nil)
	dir := t.TempDir()
	_, _, err := doParts(t, &Download{URL: srv.URL, Keys: testKeys, Dir: dir})
	if err == nil || !strings.Contains(err.Error(), "truncated") {
		t.Errorf("got %v", err)
	}
	assertNoFiles(t, dir)
}
