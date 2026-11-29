package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"github.com/gdamore/tcell/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestParseOptions(t *testing.T) {
	for _, tc := range []struct {
		name    string
		args    []string
		command string
		files   []string
		nmax    uint
		linear  bool
	}{
		{"list", []string{"list"}, "list", nil, 2, false},
		{"single", []string{"download", "Some Music.mp3"}, "download", []string{"Some Music.mp3"}, 2, false},
		{"queue", []string{"download", "a", "b", "c"}, "download", []string{"a", "b", "c"}, 2, false},
		{"nmax", []string{"download", "-nmax", "4", "a", "b"}, "download", []string{"a", "b"}, 4, false},
		{"trailingLinear", []string{"download", "a", "b", "-linear"}, "download", []string{"a", "b"}, 2, true},
		{"mixedFlags", []string{"-addr", "localhost:123", "download", "a", "-nmax=8", "b", "-linear=false"}, "download", []string{"a", "b"}, 8, false},
		{"literalDash", []string{"download", "--", "-music.mp3"}, "download", []string{"-music.mp3"}, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseOptions(tc.args)
			if err != nil {
				t.Fatal(err)
			}
			if got.command != tc.command || !slices.Equal(got.filenames, tc.files) || got.nmax != tc.nmax || got.linear != tc.linear {
				t.Fatalf("unexpected options: %+v", got)
			}
		})
	}
	for _, args := range [][]string{
		{}, {"no-command"}, {"list", "a"}, {"download"}, {"download", "a", "a"},
		{"download", "../a"}, {"download", `..\a`}, {"download", "C:a"}, {"download", "a\nb"},
		{"download", "a", "-nmax"}, {"download", "a", "-nmax", "-1"},
		{"download", "a", "-nmax", "4294967296"}, {"download", "a", "-linear=bad"},
		{"download", "a", "-unknown"}, {"list", "-timeout", "-1s"},
	} {
		if _, err := parseOptions(args); err == nil {
			t.Errorf("expected error for %q", args)
		}
	}
	if _, err := parseOptions([]string{"-help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("help: %v", err)
	}
}

type routeCall struct {
	method string
	names  []string
	nmax   uint32
}
type routingService struct {
	pb.UnimplementedDownloadServiceServer
	calls chan routeCall
}

func (s *routingService) GetCatalogue(context.Context, *pb.CatalogueRequest) (*pb.Catalogue, error) {
	s.calls <- routeCall{method: "GetCatalogue"}
	return &pb.Catalogue{Files: []*pb.MusicFile{{Filename: "a.mp3"}, {Filename: "b.mp3"}}}, nil
}
func (s *routingService) DownloadMusic(req *pb.DownloadRequest, stream grpc.ServerStreamingServer[pb.FileChunk]) error {
	s.calls <- routeCall{method: "DownloadMusic", names: []string{req.GetFilename()}}
	if err := stream.Send(&pb.FileChunk{Data: []byte("partial")}); err != nil {
		return err
	}
	if req.GetFilename() == "missing.mp3" {
		return status.Error(codes.NotFound, "file not found")
	}
	return stream.Send(&pb.FileChunk{Data: []byte("-music")})
}
func sendFiles(req *pb.MultipleDownloadRequest, stream grpc.ServerStreamingServer[pb.MultipleFileChunk]) error {
	for _, name := range req.GetFilenames() {
		if err := stream.Send(&pb.MultipleFileChunk{Filename: name, Chunk: &pb.FileChunk{Data: []byte("partial-music")}}); err != nil {
			return err
		}
		if name == "missing.mp3" {
			return status.Error(codes.NotFound, "file not found")
		}
		if name == "incomplete.mp3" {
			return nil
		}
		if err := stream.Send(&pb.MultipleFileChunk{Filename: name, Completed: true}); err != nil {
			return err
		}
	}
	return nil
}
func (s *routingService) DownloadWithQueue(req *pb.MultipleDownloadRequest, stream grpc.ServerStreamingServer[pb.MultipleFileChunk]) error {
	s.calls <- routeCall{"DownloadWithQueue", req.GetFilenames(), req.GetMaxConcurrent()}
	return sendFiles(req, stream)
}
func (s *routingService) DownloadMultipleLinear(req *pb.MultipleDownloadRequest, stream grpc.ServerStreamingServer[pb.MultipleFileChunk]) error {
	s.calls <- routeCall{"DownloadMultipleLinear", req.GetFilenames(), req.GetMaxConcurrent()}
	return sendFiles(req, stream)
}

// Uses the real CLI executable to verify command routing, flags in either
// position, human-readable output, default output directory, and failed-file
// cleanup without coupling these assertions to download-service internals.
func checkCommands(t *testing.T, cli string) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &routingService{calls: make(chan routeCall, 10)}
	server := grpc.NewServer()
	pb.RegisterDownloadServiceServer(server, service)
	go server.Serve(listener)
	defer server.Stop()
	for _, tc := range []struct {
		name   string
		args   []string
		method string
		names  []string
		nmax   uint32
		output string
		fails  bool
	}{
		{"list", []string{"list"}, "GetCatalogue", nil, 0, "a.mp3\nb.mp3\n", false},
		{"single", []string{"download", "a.mp3"}, "DownloadMusic", []string{"a.mp3"}, 0, "Finished downloading", false},
		{"defaultQueue", []string{"download", "a.mp3", "b.mp3", "c.mp3"}, "DownloadWithQueue", []string{"a.mp3", "b.mp3", "c.mp3"}, 2, "All 3 file(s)", false},
		{"nmax4", []string{"download", "-nmax", "4", "a", "b", "c", "d", "e"}, "DownloadWithQueue", []string{"a", "b", "c", "d", "e"}, 4, "All 5 file(s)", false},
		{"linearTrailing", []string{"download", "a.mp3", "b.mp3", "-linear"}, "DownloadMultipleLinear", []string{"a.mp3", "b.mp3"}, 2, "All 2 file(s)", false},
		{"warning", []string{"download", "a.mp3", "b.mp3", "-nmax", "8"}, "DownloadWithQueue", []string{"a.mp3", "b.mp3"}, 8, "Warning: -nmax 8 exceeds 2 files", false},
		{"singleError", []string{"download", "missing.mp3"}, "DownloadMusic", []string{"missing.mp3"}, 0, "NotFound", true},
		{"queueError", []string{"download", "missing.mp3", "b.mp3"}, "DownloadWithQueue", []string{"missing.mp3", "b.mp3"}, 2, "NotFound", true},
		{"incompleteStream", []string{"download", "incomplete.mp3", "b.mp3"}, "DownloadWithQueue", []string{"incomplete.mp3", "b.mp3"}, 2, "incomplete file transfers", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			args := append([]string{"-addr", listener.Addr().String(), "-timeout", "5s"}, tc.args...)
			cmd := exec.CommandContext(ctx, cli, args...)
			cmd.Dir = dir
			output, err := cmd.CombinedOutput()
			if (err != nil) != tc.fails {
				t.Fatalf("exit: %v\n%s", err, output)
			}
			if !strings.Contains(string(output), tc.output) {
				t.Errorf("missing %q:\n%s", tc.output, output)
			}
			if bytes.Contains(output, []byte("\x1b[")) {
				t.Error("escape codes in redirected output")
			}
			if bytes.Contains(output, []byte("DATA RACE")) {
				t.Errorf("race: %s", output)
			}
			select {
			case call := <-service.calls:
				if call.method != tc.method || !reflect.DeepEqual(call.names, tc.names) || call.nmax != tc.nmax {
					t.Errorf("unexpected RPC: %+v", call)
				}
			default:
				t.Fatal("no RPC recorded")
			}
			if tc.method == "GetCatalogue" {
				return
			}
			entries, err := os.ReadDir(filepath.Join(dir, "downloaded_music"))
			if err != nil {
				t.Fatal(err)
			}
			if tc.fails {
				if len(entries) != 0 {
					t.Fatalf("partial files left behind: %v", entries)
				}
				return
			}
			for _, name := range tc.names {
				data, err := os.ReadFile(filepath.Join(dir, "downloaded_music", name))
				if err != nil || string(data) != "partial-music" {
					t.Errorf("%s: %q, %v", name, data, err)
				}
			}
		})
	}
}

// Only the methods used by our rendering/event loop are overridden. Embedding
// Screen makes a lightweight test double without depending on terminal hardware.
type testScreen struct {
	tcell.Screen
	events   chan tcell.Event
	lines    map[int]string
	finished bool
	onShow   func()
}

func (s *testScreen) Clear()                       { s.lines = make(map[int]string) }
func (s *testScreen) PutStr(_, y int, text string) { s.lines[y] = text }
func (s *testScreen) Size() (int, int)             { return 120, 8 }
func (s *testScreen) Show() {
	if s.onShow != nil {
		s.onShow()
	}
}
func (s *testScreen) Sync()                    {}
func (s *testScreen) Fini()                    { s.finished = true }
func (s *testScreen) EventQ() chan tcell.Event { return s.events }

func TestProgress(t *testing.T) {
	now := time.Now()
	active := fileProgress{name: "a.mp3", received: 1024, started: now.Add(-time.Second)}
	if line := progressLine(active, 1, now); !strings.Contains(line, "size unknown") || strings.Contains(line, "100%") {
		t.Fatal(line)
	}
	active.complete = true
	if line := progressLine(active, 1, now); !strings.Contains(line, "100% done") {
		t.Fatal(line)
	}
	screen := &testScreen{events: make(chan tcell.Event, 1)}
	screen.events <- tcell.NewEventKey(tcell.KeyCtrlC, "", tcell.ModNone)
	err := terminalDownloads(context.Background(), screen, newProgressState([]string{"a.mp3"}), func(ctx context.Context, update progressUpdate) error {
		update("a.mp3", 10, false)
		<-ctx.Done()
		return ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || !screen.finished {
		t.Fatalf("cancel=%v restored=%v", err, screen.finished)
	}
}

func TestCompletedProgressWaitsForQuit(t *testing.T) {
	for _, exit := range []string{"q", "CtrlC", "context"} {
		t.Run(exit, func(t *testing.T) {
			screen := &testScreen{events: make(chan tcell.Event, 1)}
			displayed := make(chan struct{}, 1)
			screen.onShow = func() {
				if strings.Contains(screen.lines[0], "Press q to quit") && strings.Contains(screen.lines[2], "100% done") {
					select {
					case displayed <- struct{}{}:
					default:
					}
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			done := make(chan error, 1)
			go func() {
				done <- terminalDownloads(ctx, screen, newProgressState([]string{"a.mp3"}), func(_ context.Context, update progressUpdate) error {
					update("a.mp3", 1024, true)
					return nil
				})
			}()
			select {
			case <-displayed:
			case <-time.After(5 * time.Second):
				t.Fatal("completed bars and quit prompt were not displayed")
			}
			select {
			case err := <-done:
				t.Fatalf("screen exited before quit: %v", err)
			case <-time.After(150 * time.Millisecond):
			}
			switch exit {
			case "q":
				screen.events <- tcell.NewEventKey(tcell.KeyRune, "q", tcell.ModNone)
			case "CtrlC":
				screen.events <- tcell.NewEventKey(tcell.KeyCtrlC, "", tcell.ModNone)
			case "context":
				cancel()
			}
			select {
			case err := <-done:
				if err != nil {
					t.Fatal(err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("UI did not exit after quit")
			}
			if !screen.finished {
				t.Error("terminal was not restored")
			}
		})
	}
}

func TestConcurrencyInProgressHeader(t *testing.T) {
	for _, tc := range []struct {
		name string
		args []string
		want int
	}{
		{"single", []string{"download", "a"}, 1},
		{"defaultQueue", []string{"download", "a", "b", "c"}, 2},
		{"cappedQueue", []string{"download", "-nmax", "8", "a", "b"}, 2},
		{"explicitQueue", []string{"download", "-nmax", "3", "a", "b", "c", "d"}, 3},
		{"linear", []string{"download", "a", "b", "-linear"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts, err := parseOptions(tc.args)
			if err != nil {
				t.Fatal(err)
			}
			concurrency := opts.downloadConcurrency()
			if concurrency != tc.want {
				t.Fatalf("concurrency=%d, want %d", concurrency, tc.want)
			}
			for _, finished := range []bool{false, true} {
				screen := &testScreen{}
				drawProgress(screen, newProgressState(opts.filenames).snapshot(), 0, 0, finished, concurrency)
				if !strings.Contains(screen.lines[0], fmt.Sprintf("Concurrency: %d |", tc.want)) {
					t.Fatalf("finished=%v: missing concurrency in %q", finished, screen.lines[0])
				}
			}
		})
	}
}

func TestFailedProgressExitsWithoutQuit(t *testing.T) {
	screen := &testScreen{events: make(chan tcell.Event, 1)}
	failure := errors.New("download failed")
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err := terminalDownloads(ctx, screen, newProgressState([]string{"a.mp3"}), func(context.Context, progressUpdate) error { return failure })
	if !errors.Is(err, failure) || !screen.finished {
		t.Fatalf("error=%v restored=%v", err, screen.finished)
	}
}
