package got

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	// How much of the file the first request asks for. This covers all that comes
	// before the media in most fragmented MP4 files.
	probeSize = 64 << 10

	// An index of a day in one-second segments is smaller than this.
	maxSidxSize = 4 << 20

	// Each connection gets several chunks, so that at the end, the fast ones can
	// take over work from the slow ones.
	chunksPerConnection = 4

	// Above this, larger chunks don't save time.
	defaultMaxChunkSize = 16 << 20
)

// Reuse large copy buffers across goroutines to reduce allocations/GC.
// 1MiB is usually large enough to be syscall-efficient without exploding RAM.
var copyBufPool = sync.Pool{New: func() any { return make([]byte, 1024*1024) }}

type (
	// Info holds downloadable file info.
	Info struct {
		Size      uint64
		Rangeable bool
		SidxAll   []*SidxRanges
	}

	// ProgressFunc to show progress state, called by RunProgress based on interval.
	ProgressFunc func(d *Download)

	// Download holds downloadable file config and infos.
	Download struct {
		// These come first because atomic needs them aligned on 32-bit systems.
		size         uint64
		speed        uint64 // in bytes per second
		decrypted    uint64
		decryptSpeed uint64

		Client *http.Client

		Concurrency uint

		URL, Dir, Dest string

		Interval, ChunkSize, MinChunkSize, MaxChunkSize uint64

		Header []GotHeader

		StopProgress bool

		path string

		unsafeName string

		ctx context.Context

		parts *partSizes // set by Init

		info *Info

		chunks []*Chunk

		startedAt time.Time

		Keys []*RawKeys

		// SkipKeyCheck saves the moment it takes to find out if a key is wrong. With a
		// wrong key, the file is then garbage, without an error.
		SkipKeyCheck bool

		// Segments are the parts of the file, in order, if it is stored in pieces.
		// They are downloaded instead of URL, and joined into one file.
		Segments []Segment

		// Playlist means that URL is an HLS media playlist (.m3u8) that lists the
		// parts. With Keys, this goes without saying for a URL that ends in .m3u8.
		Playlist bool

		segments []Segment // from Segments or the playlist

		progressStop chan struct{} // ends RunProgress when closed

		autoConcurrency bool // Concurrency is only where to start
	}

	GotHeader struct {
		Key   string
		Value string
	}

	RawKeys struct {
		Kid string
		Key string
	}
)

// GetInfo asks for the start of the file to determine:
//   - total size (when available)
//   - whether the server supports byte-range requests (RFC 7233)
//   - the segment index (sidx) of a fragmented MP4, if there is one
//
// IMPORTANT: This method must NOT download the file to disk.
// The actual download happens in Start() so progress reporting can run.
func (d *Download) GetInfo() (*Info, error) {
	info, head, err := d.probe(probeSize)

	// Servers should cut a range to the size of the file, but some refuse it.
	var status *statusError
	if errors.As(err, &status) && status.code == http.StatusRequestedRangeNotSatisfiable {
		info, head, err = d.probe(1)
	}
	if err != nil {
		return &Info{}, err
	}
	if info.Rangeable {
		info.SidxAll = d.findSidx(head, int64(info.Size))
	}
	return info, nil
}

// probe requests the first n bytes of the file, and returns them if the server
// supports ranges.
func (d *Download) probe(n int64) (info *Info, head []byte, err error) {
	header := append(d.Header[:len(d.Header):len(d.Header)], GotHeader{"Range", fmt.Sprintf("bytes=0-%d", n-1)})

	var res *http.Response
	err = retry(d.ctx, probeTries, func() (bool, error) {
		return false, d.do(d.ctx, d.URL, header, func(r *http.Response, body io.Reader) (err error) {
			if res = r; res.StatusCode >= 300 {
				return newStatusError("response status code is not ok:", res)
			}
			// Do NOT read the body otherwise: it is the whole file.
			if res.StatusCode == http.StatusPartialContent {
				head, err = io.ReadAll(io.LimitReader(body, n))
			}
			return err
		})
	})
	if err != nil {
		return nil, nil, err
	}

	// Capture Content-Disposition filename (non-trusted) if present.
	d.unsafeName = res.Header.Get("content-disposition")

	// Range not supported (server may ignore Range and respond 200).
	if res.StatusCode != http.StatusPartialContent {
		info = &Info{}
		if res.ContentLength > 0 {
			info.Size = uint64(res.ContentLength)
		}
		return info, nil, nil
	}

	cr := res.Header.Get("content-range")
	if cr == "" {
		return nil, nil, fmt.Errorf("expected content-range header on 206 response")
	}
	l := strings.Split(cr, "/")
	if len(l) != 2 {
		return nil, nil, fmt.Errorf("invalid content-range header: %s", cr)
	}
	length, err := strconv.ParseUint(l[1], 10, 64)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid content-range total size: %s", cr)
	}
	return &Info{Size: length, Rangeable: true}, head, nil
}

// findSidx returns the segment indexes in front of the first fragment, given the
// start of the file. It skips from box to box, so it needs little of the file. It
// never errors GetInfo().
func (d *Download) findSidx(head []byte, size int64) []*SidxRanges {
	var (
		found []*SidxRanges
		base  int64 // where head is in the file
	)
	fetch := func(from, n int64) bool {
		if n > size-from {
			n = size - from
		}
		var b bytes.Buffer
		err := d.transfer(d.ctx, d.URL, &Chunk{Start: uint64(from), End: uint64(from + n - 1)}, &b, nil)
		head, base = b.Bytes(), from
		return err == nil
	}

	for at, boxes := int64(0), 0; size-at >= 8 && boxes < 64; boxes++ {
		// 16 bytes is the longest box header.
		if end := base + int64(len(head)); at+16 > end && end < size && !fetch(at, probeSize) {
			break
		}
		hdr, typ, n, err := readBoxHeader(bytes.NewReader(head[at-base:]))
		if err != nil || boxes == 0 && !isLeadingBox(typ) || typ == "moof" || typ == "mdat" ||
			n < int64(len(hdr)) || n > size-at {
			break
		}
		if typ == "sidx" {
			if n > maxSidxSize || at+n > base+int64(len(head)) && !fetch(at, max(n, probeSize)) {
				break
			}
			sidx, err := FromReadSeekerAll(bytes.NewReader(head[at-base:][:n]))
			if err != nil {
				break
			}
			for _, r := range sidx {
				r.Init.End += at
				for i := range r.Segments {
					r.Segments[i].Start += at
					r.Segments[i].End += at
				}
				found = append(found, r)
			}
		}
		at += n
	}
	return found
}

// Init set defaults and split file into chunks and gets Info,
// you should call Init before Start
func (d *Download) Init() (err error) {

	// Set start time.
	d.startedAt = time.Now()

	// Set default client.
	if d.Client == nil {
		d.Client = DefaultClient
	}

	// Set default context.
	if d.ctx == nil {
		d.ctx = context.Background()
	}

	// Set concurrency default.
	if d.Concurrency == 0 {
		d.Concurrency = getDefaultConcurrency()
		d.autoConcurrency = true
	}

	// Reset progress counters in case Download is reused.
	atomic.StoreUint64(&d.size, 0)
	atomic.StoreUint64(&d.speed, 0)
	atomic.StoreUint64(&d.decrypted, 0)
	atomic.StoreUint64(&d.decryptSpeed, 0)
	d.parts = new(partSizes)

	d.segments = d.Segments
	if len(d.segments) == 0 && (d.Playlist || len(d.Keys) > 0 && isPlaylistURL(d.URL)) {
		if d.segments, err = d.fetchPlaylist(); err != nil {
			return err
		}
	}
	if len(d.segments) > 0 {
		// The total size is only known if all parts are byte ranges. Asking for it
		// would take a request for each part.
		size, all := segmentsSize(d.segments)
		d.info = &Info{}
		if all {
			d.info.Size = size
		}
		if d.ChunkSize == 0 {
			d.ChunkSize = d.defaultChunkSize(size)
		}
		return nil
	}

	// Get URL info and partial content support state (no disk IO here).
	if d.info, err = d.GetInfo(); err != nil {
		return err
	}

	// If the server doesn't support ranges, we'll download in Start() with a single GET.
	if d.info.Rangeable == false {
		return nil
	}

	// Set default chunk size
	if d.ChunkSize == 0 {
		d.ChunkSize = d.defaultChunkSize(d.info.Size)
	}

	// If user provided a chunk size bigger than (or equal to) the file,
	// force a single chunk download.
	if d.ChunkSize >= d.info.Size {
		d.ChunkSize = d.info.Size
	}

	// Files too small to split, and empty ones.
	if d.ChunkSize == 0 {
		d.ChunkSize = 1
	}

	chunksLen := (d.info.Size + d.ChunkSize - 1) / d.ChunkSize

	if chunksLen == 0 {
		chunksLen = 1
	}

	d.chunks = make([]*Chunk, 0, chunksLen)

	for i := uint64(0); i < chunksLen; i++ {
		chunk := new(Chunk)
		d.chunks = append(d.chunks, chunk)

		chunk.Start = d.ChunkSize * i
		chunk.End = chunk.Start + d.ChunkSize - 1

		if chunk.End >= d.info.Size || i == chunksLen-1 {
			chunk.End = d.info.Size - 1
			break
		}
	}

	return nil
}

// Start downloads the file chunks, and merges them.
// Must be called only after init
func (d *Download) Start() (err error) {
	if len(d.segments) > 0 || len(d.Keys) > 0 {
		_, _, err := d.DownloadPartsIntoFinalDir(d.ctx)
		return err
	}

	filePath := d.Path()
	if err := os.MkdirAll(filepath.Dir(filePath), os.ModePerm); err != nil {
		return err
	}

	file, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer func() {
		if closeErr := file.Close(); err == nil {
			err = closeErr
		}
		// An unfinished file has its full size already, so it would pass for a
		// complete one. Leave devices like /dev/null alone.
		if err != nil {
			if st, statErr := os.Lstat(filePath); statErr == nil && st.Mode().IsRegular() {
				_ = os.Remove(filePath)
			}
		}
	}()

	// Single-stream download fallback.
	if !d.info.Rangeable {
		return d.transfer(d.ctx, d.URL, nil, io.MultiWriter(file, d), nil)
	}

	// Allocate the file completely so that we can write concurrently.
	if err := file.Truncate(int64(d.TotalSize())); err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(d.ctx)
	defer cancel()

	return d.forEach(ctx, cancel, len(d.chunks), func(ctx context.Context, i int) error {
		return d.DownloadChunk(ctx, d.chunks[i], &OffsetWriter{file, int64(d.chunks[i].Start)})
	})
}

// StartToTempParts downloads to a temp directory as:
//
//	_init.mp4 + 0000.mp4s, 0001.mp4s, ... (when sidx exists)
//
// or just numbered parts (fallback).
func (d *Download) StartToTempParts(ctx context.Context) (string, []string, error) {
	// Ensure init was called and chunk plan computed.
	// (Init() is required before Start() too, but callers might not have done it.)
	if d.info == nil || (d.IsRangeable() && len(d.chunks) == 0 && (d.info.SidxAll == nil || len(d.info.SidxAll) == 0)) {
		if ctx != nil {
			d.ctx = ctx
		}
		if err := d.Init(); err != nil {
			return "", nil, err
		}
	}

	return d.DownloadPartsIntoFinalDir(ctx)
}

// RunProgress runs ProgressFunc based on Interval and measures the speed.
func (d *Download) RunProgress(fn ProgressFunc) {
	var download, decrypt meter
	update := func() {
		now := time.Now()
		atomic.StoreUint64(&d.speed, download.add(now, d.Size()))
		atomic.StoreUint64(&d.decryptSpeed, decrypt.add(now, d.Decrypted()))
		fn(d)
	}

	// Always emit final progress update
	defer update()

	// Set default interval.
	if d.Interval == 0 {
		d.Interval = uint64(150/runtime.NumCPU()) + 1
	}

	ticker := time.NewTicker(time.Duration(d.Interval) * time.Millisecond)
	defer ticker.Stop()

	// Show initial progress file for tiny files
	update()

	for {
		select {
		case <-d.ctx.Done():
			return

		case <-d.progressStop:
			return

		case <-ticker.C:
			if d.StopProgress {
				return
			}

			update()
		}
	}
}

// Context returns download context.
func (d *Download) Context() context.Context {
	return d.ctx
}

// TotalSize returns file total size (0 if unknown).
func (d *Download) TotalSize() uint64 {
	return d.info.Size
}

// Size returns downloaded size.
func (d *Download) Size() uint64 {
	return atomic.LoadUint64(&d.size)
}

// AvgSpeed returns average download speed.
func (d *Download) AvgSpeed() uint64 {

	if totalMills := d.TotalCost().Milliseconds(); totalMills > 0 {
		return atomic.LoadUint64(&d.size) * 1000 / uint64(totalMills)
	}

	return 0
}

// TotalCost returns download duration.
func (d *Download) TotalCost() time.Duration {
	return time.Since(d.startedAt)
}

// Write updates progress size.
func (d *Download) Write(b []byte) (int, error) {
	n := len(b)
	atomic.AddUint64(&d.size, uint64(n))
	return n, nil
}

// IsRangeable returns file server partial content support state.
func (d *Download) IsRangeable() bool {
	return d.info.Rangeable
}

// forEach calls fn with 0 to n-1, several at a time: as many as Concurrency says,
// or fewer if the server refuses some. If nobody has set it, there may be more. The
// first error calls cancel, and is returned once all calls have ended.
func (d *Download) forEach(ctx context.Context, cancel context.CancelFunc, n int, fn func(ctx context.Context, i int) error) error {
	var (
		wg       sync.WaitGroup
		once     sync.Once
		firstErr error
	)

	max := int(d.Concurrency)
	if d.autoConcurrency {
		max = maxAutoConnections
	}
	s := newSlots(int(d.Concurrency), max)
	if d.autoConcurrency {
		tuneCtx, stop := context.WithCancel(ctx)
		defer wg.Wait()
		defer stop()
		wg.Add(1)
		go func() {
			defer wg.Done()
			s.tune(func() (float64, bool) { return d.measureSpeed(tuneCtx) })
		}()
	}

	var calls sync.WaitGroup
	for i := 0; i < n; i++ {
		if s.acquire(ctx, false) != nil {
			break
		}
		calls.Add(1)

		go func(i int) {
			defer calls.Done()

			err := fn(context.WithValue(ctx, slotsKey{}, s), i)
			s.release(err == nil)
			if err != nil {
				once.Do(func() {
					firstErr = err
					// Stop the rest of the requests ASAP.
					cancel()
				})
			}
		}(i)
	}

	calls.Wait()

	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// Return constant path which will not change once the download starts
func (d *Download) Path() string {

	// Set the default path
	if d.path == "" {

		d.path = GetFilename(d.URL) // default case
		if d.Dest != "" {
			d.path = d.Dest
		} else if d.unsafeName != "" {
			if path := getNameFromHeader(d.unsafeName); path != "" {
				d.path = path
			}
		}
		// Name the result after its parts, not after the playlist.
		if len(d.segments) > 0 && d.Dest == "" {
			ext := ".mp4"
			if u, err := url.Parse(d.segments[0].URL); err == nil {
				switch e := strings.ToLower(filepath.Ext(u.Path)); e {
				case ".ts", ".vtt", ".srt":
					ext = e
				}
			}
			d.path = strings.TrimSuffix(d.path, filepath.Ext(d.path)) + ext
		}
		d.path = filepath.Join(d.Dir, d.path)
	}

	return d.path
}

func (d *Download) addProgress(n int) {
	atomic.AddUint64(&d.size, uint64(n))
}

// DownloadChunk downloads a file chunk.
func (d *Download) DownloadChunk(ctx context.Context, c *Chunk, dest io.Writer) error {
	return d.transfer(ctx, d.URL, c, io.MultiWriter(dest, d), nil) // d counts the bytes
}

// NewDownload returns new *Download with context.
func NewDownload(ctx context.Context, URL, dest string) *Download {
	return &Download{
		ctx:    ctx,
		URL:    URL,
		Dest:   dest,
		Client: DefaultClient,
	}
}

func getDefaultConcurrency() uint {

	c := uint(runtime.NumCPU() * 3)

	// Set default max concurrency to 20.
	if c > 64 {
		c = 64
	}

	// Set default min concurrency to 8. It's the network that counts, not the CPU.
	if c < 8 {
		c = 8
	}

	return c
}

func (d *Download) defaultChunkSize(totalSize uint64) uint64 {
	limit := d.MaxChunkSize
	if limit == 0 {
		limit = max(defaultMaxChunkSize, d.MinChunkSize)
	}
	connections := uint64(d.Concurrency)
	if d.autoConcurrency { // there may be more later
		connections = max(connections, maxAutoConnections/2)
	}
	return getDefaultChunkSize(totalSize, d.MinChunkSize, limit, connections*chunksPerConnection)
}

func getDefaultChunkSize(totalSize, min, max, concurrency uint64) uint64 {

	cs := totalSize / concurrency

	// if chunk size >= 102400000 bytes set default to (ChunkSize / 2)
	if cs >= 102400000 {
		cs = cs / 2
	}

	// Set default min chunk size to 2m, or file size / 2
	if min == 0 {

		min = 2097152

		if min >= totalSize {
			min = totalSize / 2
		}
	}

	// if Chunk size < Min size set chunk size to min.
	if cs < min {
		cs = min
	}

	// Change ChunkSize if MaxChunkSize are set and ChunkSize > Max size
	if max > 0 && cs > max {
		cs = max
	}

	// When chunk size > total file size, divide chunk / 2
	if cs >= totalSize {
		cs = totalSize / 2
	}

	return cs
}
