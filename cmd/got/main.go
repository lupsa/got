package main

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/melbahja/got"
	"github.com/urfave/cli/v2"
)

var (
	version     string
	HeaderSlice []got.GotHeader
	KeySlice    []*got.RawKeys
)

func main() {

	out := newScreen()
	log.SetOutput(out)
	handler := slog.NewTextHandler(out, &slog.HandlerOptions{Level: slog.LevelInfo})
	got.Logger = slog.New(handler)

	// New context.
	ctx, cancel := context.WithCancel(context.Background())

	interruptChan := make(chan os.Signal, 1)

	signal.Notify(interruptChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-interruptChan
		cancel()
		signal.Stop(interruptChan)
	}()

	// CLI app.
	app := &cli.App{
		Name:  "Got",
		Usage: "The fastest http downloader.",
		Flags: []cli.Flag{
			&cli.StringFlag{
				Name:    "output",
				Usage:   "Download `path`, if dir passed the path witll be `dir + output`.",
				Aliases: []string{"o"},
			},
			&cli.StringFlag{
				Name:    "dir",
				Usage:   "Save downloaded file to a `directory`.",
				Aliases: []string{"d"},
			},
			&cli.StringFlag{
				Name:    "file",
				Usage:   "Batch download from list of urls in a `file`.",
				Aliases: []string{"bf", "f"},
			},
			&cli.Uint64Flag{
				Name:    "size",
				Usage:   "Chunk size in `bytes` to split the file.",
				Aliases: []string{"chunk"},
			},
			&cli.UintFlag{
				Name:    "concurrency",
				Usage:   "Chunks that will be downloaded concurrently. By default, got finds out how many are fastest.",
				Aliases: []string{"c"},
			},
			&cli.StringSliceFlag{
				Name:    "header",
				Usage:   `Set these HTTP-Headers on the requests. The format has to be: -H "Key: Value"`,
				Aliases: []string{"H"},
			},
			&cli.StringFlag{
				Name:    "proxy",
				Usage:   "Use this proxy: http://, https:// or socks5://[user:password@]host:port. By default, HTTPS_PROXY and HTTP_PROXY are used.",
				Aliases: []string{"x"},
			},
			&cli.StringFlag{
				Name:    "agent",
				Usage:   `Set user agent for got HTTP requests.`,
				Aliases: []string{"u"},
			},
			&cli.StringSliceFlag{
				Name:    "key",
				Usage:   `Decrypt while downloading, with this kid:key. Repeatable. Needs flux in PATH or FLUX_PATH.`,
				Aliases: []string{"k"},
			},
			&cli.BoolFlag{
				Name:  "skip-key-check",
				Usage: "Don't check if the key is right. With a wrong one, you get a broken file instead of an error.",
			},
			&cli.BoolFlag{
				Name:  "parts",
				Usage: "Download into a temp directory as init + media chunks (N_m3u8DL-RE style)",
			},
			&cli.BoolFlag{
				Name:    "join",
				Usage:   "Treat the URLs as the parts of one file, in order, and join them. A single URL is a .m3u8 playlist of the parts.",
				Aliases: []string{"j"},
			},
		},
		Version: version,
		Authors: []*cli.Author{
			{
				Name:  "Mohamed Elbahja and Contributors",
				Email: "bm9qdW5r@gmail.com",
			},
		},
		Action: func(c *cli.Context) error {
			return run(ctx, c, out)
		},
	}

	if err := app.Run(os.Args); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, c *cli.Context, out *screen) error {

	g := got.NewWithContext(ctx)
	b := newBatch(out)
	g.ProgressFunc = b.update

	info, err := os.Stdin.Stat()

	if err != nil {
		return err
	}

	// Ensure output directory exists (MkdirAll is idempotent).
	if dir := c.String("dir"); dir != "" {
		if err := os.MkdirAll(dir, os.ModePerm); err != nil {
			return err
		}
	}

	if proxy := c.String("proxy"); proxy != "" {
		u, err := parseProxy(proxy)
		if err != nil {
			return err
		}
		got.DefaultClient.Transport.(*http.Transport).Proxy = http.ProxyURL(u)
	}

	// Set default user agent.
	if c.String("agent") != "" {
		got.UserAgent = c.String("agent")
	}

	// Parse headers BEFORE any downloads so they apply to stdin/file batches too.
	if c.StringSlice("header") != nil {
		raw := c.StringSlice("header")

		// urfave/cli StringSlice splits on commas, which breaks values like:
		// -H 'Accept: application/json, text/plain, */*'
		// Re-join fragments that were split by commas but are still part of the previous header.
		fixed := make([]string, 0, len(raw))
		for _, s := range raw {
			s = strings.TrimSpace(s)
			if s == "" {
				continue
			}
			if strings.Contains(s, ":") || len(fixed) == 0 {
				fixed = append(fixed, s)
			} else {
				fixed[len(fixed)-1] += ", " + s
			}
		}

		for _, h := range fixed {
			split := strings.SplitN(h, ":", 2)
			if len(split) == 1 {
				return errors.New("malformatted header " + h)
			}

			key := strings.TrimSpace(split[0])
			val := strings.TrimSpace(split[1])

			// Prevent header injection / invalid values (got log shows embedded newlines).
			val = strings.ReplaceAll(val, "\r", " ")
			val = strings.ReplaceAll(val, "\n", " ")

			HeaderSlice = append(HeaderSlice, got.GotHeader{Key: key, Value: val})
		}
	}

	if keys := c.StringSlice("key"); len(keys) > 0 {
		rawKeys := c.StringSlice("key")
		for _, s := range rawKeys {
			parts := strings.SplitN(s, ":", 2)
			if len(parts) != 2 {
				return fmt.Errorf("invalid --key %q, expected kid:key", s)
			}
			KeySlice = append(KeySlice, &got.RawKeys{
				Kid: parts[0],
				Key: parts[1],
			})
		}

	}

	if c.Bool("join") {
		if c.Bool("parts") {
			return errors.New("--join and --parts can't be used together")
		}
		return join(c, g, b, info)
	}

	// Piped stdin. Start right away, even if more URLs may come.
	if info.Mode()&os.ModeNamedPipe > 0 || info.Size() > 0 {
		if err := scanLines(os.Stdin, func(url string) error { return download(c, g, b, url) }); err != nil {
			return err
		}
	}

	var urls []string

	// Batch file.
	if c.String("file") != "" {

		file, err := os.Open(c.String("file"))

		if err != nil {
			return err
		}

		defer file.Close()

		if err := scanLines(file, func(url string) error { urls = append(urls, url); return nil }); err != nil {
			return err
		}
	}

	// Download from args.
	urls = append(urls, c.Args().Slice()...)
	b.total = b.n + len(urls)

	for _, url := range urls {
		if err := download(c, g, b, url); err != nil {
			return err
		}
	}

	b.finish()
	return nil
}

// scanLines calls fn with each line that isn't empty.
func scanLines(r io.Reader, fn func(line string) error) error {
	scanner := bufio.NewScanner(r)
	for scanner.Scan() {
		if line := strings.TrimSpace(scanner.Text()); line != "" {
			if err := fn(line); err != nil {
				return err
			}
		}
	}
	return scanner.Err()
}

// join downloads the parts of one file, from the same places as separate URLs.
func join(c *cli.Context, g *got.Got, b *batch, stdin os.FileInfo) error {
	var urls []string

	if stdin.Mode()&os.ModeNamedPipe > 0 || stdin.Size() > 0 {
		b, err := io.ReadAll(os.Stdin)
		if err != nil {
			return err
		}
		urls = append(urls, strings.Split(string(b), "\n")...)
	}
	if c.String("file") != "" {
		b, err := os.ReadFile(c.String("file"))
		if err != nil {
			return err
		}
		urls = append(urls, strings.Split(string(b), "\n")...)
	}
	urls = append(urls, c.Args().Slice()...)

	var parts []got.Segment
	for _, u := range urls {
		u = strings.TrimSpace(u)
		if u == "" {
			continue
		}
		if strings.HasPrefix(u, "#") {
			return fmt.Errorf("%q is not a URL. To use a playlist, pass the URL of the .m3u8", u)
		}
		u, err := getURL(u)
		if err != nil {
			return err
		}
		parts = append(parts, got.Segment{URL: u})
	}

	dl := newDownload(c)
	switch len(parts) {
	case 0:
		return errors.New("--join needs the URLs of the parts, or of a .m3u8 playlist")
	case 1:
		dl.URL, dl.Playlist = parts[0].URL, true
	default:
		dl.Segments = parts
	}
	b.total = 1
	b.next(parts[0].URL)
	if err := g.Do(dl); err != nil {
		return err
	}
	b.done(dl)
	return nil
}

func newDownload(c *cli.Context) *got.Download {
	return &got.Download{
		Dir:          c.String("dir"),
		Dest:         c.String("output"),
		Header:       HeaderSlice,
		Keys:         KeySlice,
		SkipKeyCheck: c.Bool("skip-key-check"),
		Interval:     150,
		ChunkSize:    c.Uint64("size"),
		Concurrency:  c.Uint("concurrency"),
	}
}

func download(c *cli.Context, g *got.Got, b *batch, url string) (err error) {

	if url, err = getURL(url); err != nil {
		return err
	}

	dl := newDownload(c)
	dl.URL = url
	b.next(url)

	if c.Bool("parts") && len(KeySlice) == 0 {
		out, _, err := g.DoParts(dl)
		if err != nil {
			return withURL(url, err)
		}
		b.screen.print("Parts written to: " + out)
		return nil
	}

	if err := g.Do(dl); err != nil {
		return withURL(url, err)
	}
	b.done(dl)
	return nil
}

func parseProxy(proxy string) (*url.URL, error) {
	if !strings.Contains(proxy, "://") {
		proxy = "http://" + proxy
	}
	u, err := url.Parse(proxy)
	if err != nil {
		return nil, errors.New("invalid --proxy") // the error would show the password
	}
	switch u.Scheme {
	case "http", "https", "socks5", "socks5h":
	default:
		return nil, fmt.Errorf("invalid --proxy: %s:// is not supported", u.Scheme)
	}
	if u.Hostname() == "" {
		return nil, errors.New("invalid --proxy: there is no host")
	}
	return u, nil
}

func getURL(URL string) (string, error) {

	// net/url parses inputs without a scheme as a *path* (e.g. "example.com/a"),
	// which would turn into "https:example.com/a" if we only set u.Scheme.
	// Prefix a scheme explicitly so we reliably get "https://...".
	if !strings.Contains(URL, "://") {
		URL = "https://" + URL
	}

	u, err := url.Parse(URL)

	if err != nil {
		return "", err
	}

	return u.String(), nil
}
