package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
	"unicode"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const usage = `Usage:
  cli [options] list
  cli [options] download [options] filename [filename ...] [options]

Commands:
  list                   List the remote music catalogue
  download               Download one or more files into ./downloaded_music/

Options (may appear before or after filenames):
  -addr address          Download service address (default localhost:50052)
  -nmax N                Queue worker limit, 2 through 8 (default 2)
  -linear                Use sequential RPC for multiple files
  -output directory      Download directory (default downloaded_music)
  -timeout duration      Overall timeout (default 0, disabled)
  -no-ui                 Use plain progress output instead of the terminal UI
  -h, -help              Show help
  --                     Treat the remaining arguments literally
`

type options struct {
	command, addr, output string
	filenames             []string
	nmax                  uint
	linear, noUI          bool
	timeout               time.Duration
}

// flag.FlagSet normally stops at the first positional argument. Collect options
// separately to also support "download a.mp3 b.mp3 -linear". Values immediately
// following an option are kept together, even when they begin with a dash.
func parseOptions(args []string) (options, error) {
	var opts options
	fs := flag.NewFlagSet("cli", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	fs.StringVar(&opts.addr, "addr", "localhost:50052", "")
	fs.StringVar(&opts.output, "output", "downloaded_music", "")
	fs.UintVar(&opts.nmax, "nmax", 2, "")
	fs.BoolVar(&opts.linear, "linear", false, "")
	fs.BoolVar(&opts.noUI, "no-ui", false, "")
	fs.DurationVar(&opts.timeout, "timeout", 0, "")
	var flags, positional []string
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positional = append(positional, args[i+1:]...)
			break
		}
		if !strings.HasPrefix(arg, "-") || arg == "-" {
			positional = append(positional, arg)
			continue
		}
		name, _, hasValue := strings.Cut(strings.TrimLeft(arg, "-"), "=")
		if name == "h" || name == "help" {
			return opts, flag.ErrHelp
		}
		f := fs.Lookup(name)
		if f == nil {
			return opts, fmt.Errorf("unknown option %q", arg)
		}
		flags = append(flags, arg)
		boolean, isBool := f.Value.(interface{ IsBoolFlag() bool })
		if !hasValue && !(isBool && boolean.IsBoolFlag()) {
			i++
			if i == len(args) {
				return opts, fmt.Errorf("option %s needs a value", arg)
			}
			flags = append(flags, args[i])
		}
	}
	if err := fs.Parse(flags); err != nil {
		return opts, err
	}
	if len(positional) == 0 {
		return opts, errors.New("expected list or download command (use -help)")
	}
	opts.command, opts.filenames = positional[0], positional[1:]
	if opts.timeout < 0 {
		return opts, errors.New("timeout must not be negative")
	}
	if uint64(opts.nmax) > uint64(^uint32(0)) {
		return opts, errors.New("nmax exceeds uint32")
	}
	switch opts.command {
	case "list":
		if len(opts.filenames) != 0 {
			return opts, errors.New("list takes no filenames")
		}
	case "download":
		if len(opts.filenames) == 0 {
			return opts, errors.New("download requires at least one filename")
		}
		seen := make(map[string]bool)
		for _, name := range opts.filenames {
			if !validFilename(name) || seen[name] {
				return opts, fmt.Errorf("invalid or duplicate filename: %q", name)
			}
			seen[name] = true
		}
	default:
		return opts, fmt.Errorf("unknown command %q (use list or download)", opts.command)
	}
	return opts, nil
}

func validFilename(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name &&
		!strings.ContainsAny(name, "/\\:") && strings.IndexFunc(name, unicode.IsControl) < 0
}

type progressUpdate func(name string, received int64, complete bool)

type partialFile struct {
	file     *os.File
	received int64
}

type downloads struct {
	dir       string
	files     map[string]*partialFile
	completed map[string]bool
	requested map[string]bool
	update    progressUpdate
}

func newDownloads(dir string, names []string, update progressUpdate) (*downloads, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("create download directory: %w", err)
	}
	d := &downloads{dir: dir, files: make(map[string]*partialFile), completed: make(map[string]bool), requested: make(map[string]bool), update: update}
	for _, name := range names {
		d.requested[name] = true
	}
	return d, nil
}
func (d *downloads) cleanup() {
	for _, partial := range d.files {
		partial.file.Close()
		os.Remove(partial.file.Name())
	}
}
func (d *downloads) write(name string, data []byte, complete bool) error {
	if !validFilename(name) || !d.requested[name] || d.completed[name] {
		return fmt.Errorf("invalid or unexpected filename: %q", name)
	}
	partial := d.files[name]
	if partial == nil {
		file, err := os.CreateTemp(d.dir, ".download-*.part")
		if err != nil {
			return fmt.Errorf("create temporary file for %q: %w", name, err)
		}
		partial = &partialFile{file: file}
		d.files[name] = partial
		if d.update != nil {
			d.update(name, 0, false)
		}
	}
	n, err := partial.file.Write(data)
	partial.received += int64(n)
	if err != nil {
		return fmt.Errorf("write %q: %w", name, err)
	}
	if n != len(data) {
		return io.ErrShortWrite
	}
	if complete {
		if err := partial.file.Close(); err != nil {
			return fmt.Errorf("close %q: %w", name, err)
		}
		if err := os.Rename(partial.file.Name(), filepath.Join(d.dir, name)); err != nil {
			return fmt.Errorf("save %q: %w", name, err)
		}
		delete(d.files, name)
		d.completed[name] = true
	}
	if d.update != nil {
		d.update(name, partial.received, complete)
	}
	return nil
}

// Single-file requests intentionally use DownloadMusic, rather than a pool.
func downloadMusic(ctx context.Context, client pb.DownloadServiceClient, name, dir string, update progressUpdate) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d, err := newDownloads(dir, []string{name}, update)
	if err != nil {
		return err
	}
	defer d.cleanup()
	stream, err := client.DownloadMusic(ctx, &pb.DownloadRequest{Filename: name})
	if err != nil {
		return err
	}
	for {
		chunk, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return d.write(name, nil, true)
		}
		if err != nil {
			return err
		}
		if err := d.write(name, chunk.GetData(), false); err != nil {
			return err
		}
	}
}

// Keep the non-UI entry point usable by the concurrency integration checks.
func downloadMultipleMusic(ctx context.Context, client pb.DownloadServiceClient, names []string, maxConcurrent uint32, linear bool, dir string) error {
	return downloadMultipleMusicProgress(ctx, client, names, maxConcurrent, linear, dir, nil)
}
func downloadMultipleMusicProgress(ctx context.Context, client pb.DownloadServiceClient, names []string, maxConcurrent uint32, linear bool, dir string, update progressUpdate) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	d, err := newDownloads(dir, names, update)
	if err != nil {
		return err
	}
	defer d.cleanup()
	request := &pb.MultipleDownloadRequest{Filenames: names, MaxConcurrent: maxConcurrent}
	var stream grpc.ServerStreamingClient[pb.MultipleFileChunk]
	if linear {
		stream, err = client.DownloadMultipleLinear(ctx, request)
	} else {
		stream, err = client.DownloadWithQueue(ctx, request)
	}
	if err != nil {
		return err
	}
	for {
		response, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			if len(d.files) != 0 || len(d.completed) != len(d.requested) {
				return errors.New("incomplete file transfers")
			}
			return nil
		}
		if err != nil {
			return err
		}
		if err := d.write(response.GetFilename(), response.GetChunk().GetData(), response.GetCompleted()); err != nil {
			return err
		}
	}
}

func (opts options) downloadConcurrency() int {
	if opts.linear || len(opts.filenames) <= 1 {
		return 1
	}
	return int(min(opts.nmax, uint(len(opts.filenames))))
}

func run() error {
	opts, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Print(usage)
		return nil
	}
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if opts.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.timeout)
		defer cancel()
	}
	conn, err := grpc.NewClient(opts.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()
	client := pb.NewDownloadServiceClient(conn)
	if opts.command == "list" {
		catalogue, err := client.GetCatalogue(ctx, &pb.CatalogueRequest{})
		if err != nil {
			return fmt.Errorf("list catalogue: %w", err)
		}
		for _, music := range catalogue.GetFiles() {
			fmt.Println(music.GetFilename())
		}
		return nil
	}
	if !opts.linear && len(opts.filenames) > 1 && opts.nmax <= 8 && opts.nmax > uint(len(opts.filenames)) {
		fmt.Fprintf(os.Stderr, "Warning: -nmax %d exceeds %d files; download-service will cap its worker count to %d.\n", opts.nmax, len(opts.filenames), len(opts.filenames))
	}
	err = showDownloads(ctx, opts.filenames, opts.downloadConcurrency(), opts.noUI, func(ctx context.Context, update progressUpdate) error {
		if len(opts.filenames) == 1 {
			return downloadMusic(ctx, client, opts.filenames[0], opts.output, update)
		}
		return downloadMultipleMusicProgress(ctx, client, opts.filenames, uint32(opts.nmax), opts.linear, opts.output, update)
	})
	if err != nil {
		return fmt.Errorf("download: %w", err)
	}
	fmt.Printf("All %d file(s) downloaded to %s\n", len(opts.filenames), opts.output)
	return nil
}
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}
