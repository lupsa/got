package got

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	// How often to try before giving up. The count starts over whenever an attempt
	// brings new data.
	transferTries = 5
	probeTries    = 3 // for the first request, so that a wrong URL fails soon

	maxRetryAfter = 30 * time.Second
)

// Variables, so that tests don't have to wait.
var (
	retryDelay   = 500 * time.Millisecond // doubles with each attempt
	stallTimeout = 30 * time.Second
)

// errStalled means that the server went silent without closing the connection.
var errStalled = errors.New("the server stopped sending data")

// statusError is an HTTP response with an unexpected status code.
type statusError struct {
	msg   string
	code  int
	after time.Duration // from Retry-After
}

func (e *statusError) Error() string { return fmt.Sprintf("%s %d", e.msg, e.code) }

func newStatusError(msg string, res *http.Response) error {
	e := &statusError{msg: msg, code: res.StatusCode}
	if s, err := strconv.Atoi(res.Header.Get("Retry-After")); err == nil && s > 0 {
		e.after = maxRetryAfter
		if s < int(maxRetryAfter/time.Second) {
			e.after = time.Duration(s) * time.Second
		}
	}
	return e
}

// connectError means that there was no response at all. The server or a proxy may
// have had enough of connections.
type connectError struct{ error }

func (e connectError) Unwrap() error { return e.error }

// isRefusal reports whether a request may have failed because there are too many at
// the same time.
func isRefusal(err error) bool {
	var status *statusError
	if errors.As(err, &status) {
		return status.code == http.StatusTooManyRequests || status.code == http.StatusServiceUnavailable
	}
	return errors.As(err, new(connectError))
}

// isCertainRefusal reports whether trying again right away makes no sense: we've been
// told when to come back, or got no answer for a long time.
func isCertainRefusal(err error) bool {
	var status *statusError
	var timeout net.Error
	return errors.As(err, &status) && status.after > 0 ||
		errors.Is(err, errStalled) || errors.As(err, &timeout) && timeout.Timeout()
}

// proxyResponse turns down connections if the proxy does, with the reason.
func proxyResponse(_ context.Context, _ *url.URL, _ *http.Request, res *http.Response) error {
	switch res.StatusCode {
	case http.StatusOK:
		return nil
	case http.StatusProxyAuthRequired:
		return newStatusError("the proxy wants another user name or password:", res)
	}
	return newStatusError("the proxy refused the connection:", res)
}

// isTransient reports whether the same request may well work next time.
func isTransient(err error) bool {
	var (
		status *statusError
		file   *fs.PathError
		dns    *net.DNSError
		cert   *tls.CertificateVerificationError
	)
	switch {
	case errors.As(err, &status):
		switch status.code {
		case http.StatusRequestTimeout, http.StatusTooEarly, http.StatusTooManyRequests,
			http.StatusInternalServerError, http.StatusBadGateway,
			http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	case errors.As(err, &file): // e.g. the disk is full
		return false
	case errors.As(err, &dns) && dns.IsNotFound, errors.As(err, &cert):
		return false
	}
	return !strings.Contains(err.Error(), "unsupported protocol scheme")
}

// retry calls try until it succeeds, fails for good, or has failed tries times
// in a row without making progress.
func retry(ctx context.Context, tries int, try func() (progress bool, err error)) error {
	delay := retryDelay
	refused := false // the last time
	for failed := 0; ; {
		progress, err := try()
		if err == nil || ctx.Err() != nil || !isTransient(err) {
			return err
		}
		if progress {
			failed, delay = 0, retryDelay
		}
		// With fewer requests at the same time, this one may work. A single refusal may
		// have another reason, though.
		if s := slotsOf(ctx); s != nil && isRefusal(err) {
			if (refused || isCertainRefusal(err)) && s.refused() {
				logDebug("Fewer connections", "after", err)
				if err := s.acquire(ctx, true); err != nil {
					return err
				}
				continue
			}
			refused = true
		} else {
			refused = false
		}
		if failed++; failed >= tries {
			return err
		}

		wait := delay
		var status *statusError
		if errors.As(err, &status) && status.after > wait {
			wait = status.after
		}
		logDebug("Trying again", "in", wait, "after", err)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
		delay *= 2
	}
}

// do sends a GET request and passes the response to read. It gives up if no data
// arrives for a while.
func (d *Download) do(ctx context.Context, URL string, header []GotHeader, read func(*http.Response, io.Reader) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	stall := time.AfterFunc(stallTimeout, func() { cancel(errStalled) })
	defer stall.Stop()

	req, err := NewRequest(ctx, "GET", URL, header)
	if err != nil {
		return err
	}
	res, err := d.Client.Do(req)
	stall.Stop()
	if err == nil {
		defer res.Body.Close()
		err = read(res, &stallReader{res.Body, stall})
	}
	if err != nil && context.Cause(ctx) == errStalled {
		err = errStalled
	}
	if err != nil && res == nil {
		err = connectError{err}
	}
	return err
}

// stallReader runs the timer only while it waits for data.
type stallReader struct {
	r     io.Reader
	timer *time.Timer
}

func (s *stallReader) Read(b []byte) (int, error) {
	s.timer.Reset(stallTimeout)
	n, err := s.r.Read(b)
	s.timer.Stop()
	return n, err
}

// transfer writes the body of URL, or only the chunk c of it, to dest. After a
// failure it tries again and carries on where it stopped. Without a chunk, sized is
// called with the size of the body as soon as the server tells, if it does.
func (d *Download) transfer(ctx context.Context, URL string, c *Chunk, dest io.Writer, sized func(int64)) error {
	var done int64
	return retry(ctx, transferTries, func() (bool, error) {
		n, err := d.transferOnce(ctx, URL, c, done, dest, sized)
		done += n
		return n > 0, err
	})
}

// transferOnce is one attempt. It leaves out the first done bytes, and returns
// how many it wrote.
func (d *Download) transferOnce(ctx context.Context, URL string, c *Chunk, done int64, dest io.Writer, sized func(int64)) (n int64, err error) {
	header := d.Header
	var contentRange string
	if c != nil {
		contentRange = fmt.Sprintf("bytes=%d-%d", c.Start+uint64(done), c.End)
		header = append(header[:len(header):len(header)], GotHeader{"Range", contentRange})
	}

	err = d.do(ctx, URL, header, func(res *http.Response, body io.Reader) error {
		want := int64(-1)
		if c == nil {
			if res.StatusCode >= 300 {
				return newStatusError("response status code is not ok:", res)
			}
			if sized != nil && res.ContentLength >= 0 {
				sized(res.ContentLength)
			}
			// Without ranges, the start comes along each time.
			if _, err := io.CopyN(io.Discard, body, done); err != nil {
				if err == io.EOF {
					err = io.ErrUnexpectedEOF
				}
				return err
			}
		} else {
			if res.StatusCode != http.StatusPartialContent {
				return newStatusError("expected 206 Partial Content, got", res)
			}
			want = int64(c.End-c.Start) + 1 - done
			if res.ContentLength != -1 && res.ContentLength != want {
				return fmt.Errorf(
					"Range request returned invalid Content-Length: %d however the range was: %s",
					res.ContentLength, contentRange,
				)
			}
			// Don't trust the server to stop at the end of the range.
			body = io.LimitReader(body, want)
		}

		buf := copyBufPool.Get().([]byte)
		defer copyBufPool.Put(buf)

		var err error
		n, err = io.CopyBuffer(dest, body, buf)
		if err == nil && want >= 0 && n != want {
			err = fmt.Errorf("range request returned %d bytes, expected %d: %w", n, want, io.ErrUnexpectedEOF)
		}
		return err
	})
	return n, err
}
