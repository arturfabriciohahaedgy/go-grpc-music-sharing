package main

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

// Holding storage RPCs open makes worker-count/cancellation assertions independent
// of file size, machine speed, and gRPC buffering.
type storageProbe struct {
	pb.UnimplementedMusicStorageServer
	mu                              sync.Mutex
	active, peak, started, canceled int
	gate                            chan struct{}
	fail                            bool
	data                            []byte
}

func (s *storageProbe) reset(fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active, s.peak, s.started, s.canceled = 0, 0, 0, 0
	s.gate = make(chan struct{})
	s.fail = fail
}
func (s *storageProbe) counts() (int, int, int, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.active, s.peak, s.started, s.canceled
}
func (s *storageProbe) GetMusic(req *pb.MusicRequest, stream grpc.ServerStreamingServer[pb.FileChunk]) error {
	s.mu.Lock()
	s.active++
	s.started++
	if s.active > s.peak {
		s.peak = s.active
	}
	gate, fail := s.gate, s.fail
	s.mu.Unlock()
	defer func() {
		s.mu.Lock()
		defer s.mu.Unlock()
		s.active--
		if stream.Context().Err() != nil {
			s.canceled++
		}
	}()
	select {
	case <-gate:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	if fail {
		if req.GetFilename() == "missing.mp3" {
			return status.Error(codes.NotFound, "file not found")
		}
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	for offset := 0; offset < len(s.data); offset += 65536 {
		end := offset + 65536
		if end > len(s.data) {
			end = len(s.data)
		}
		if err := stream.Send(&pb.FileChunk{Data: s.data[offset:end]}); err != nil {
			return err
		}
	}
	return nil
}

func eventually(t *testing.T, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out: %s", description)
}

func TestIntegration(t *testing.T) {
	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	tmp := t.TempDir()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	check, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serviceAddr := check.Addr().String()
	servicePort := check.Addr().(*net.TCPAddr).Port
	check.Close()
	build := func(pkg, name string) string {
		t.Helper()
		path := filepath.Join(tmp, name)
		cmd := exec.Command("go", "build", "-race", "-o", path, pkg)
		cmd.Dir = root
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build: %v\n%s", err, out)
		}
		return path
	}
	service := build("./cmd/download-service", "download-service")
	cli := build("./cmd/cli", "cli")
	t.Run("Commands", func(t *testing.T) { checkCommands(t, cli) })
	probe := &storageProbe{data: bytes.Repeat([]byte("grpc-music-integrity\x00"), 10000)}
	probe.reset(false)
	server := grpc.NewServer()
	pb.RegisterMusicStorageServer(server, probe)
	go server.Serve(listener)
	defer server.Stop()
	logPath := filepath.Join(tmp, "service.log")
	logFile, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	cmd := exec.Command(service, "-addr", "127.0.0.1",
		"-port", fmt.Sprint(listener.Addr().(*net.TCPAddr).Port),
		"-listen-port", fmt.Sprint(servicePort))
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cmd.Process.Signal(os.Interrupt)
		cmd.Wait()
		data, _ := os.ReadFile(logPath)
		if bytes.Contains(data, []byte("DATA RACE")) {
			t.Errorf("service race detector:\n%s", data)
		}
	}()
	eventually(t, "download service ready", func() bool {
		c, err := net.DialTimeout("tcp", serviceAddr, 100*time.Millisecond)
		if err == nil {
			c.Close()
			return true
		}
		return false
	})
	conn, err := grpc.NewClient(serviceAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := pb.NewDownloadServiceClient(conn)
	start := func(names []string, limit uint32, dir string) <-chan error {
		done := make(chan error, 1)
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			done <- downloadMultipleMusic(ctx, client, names, limit, false, dir)
		}()
		return done
	}
	waitResult := func(t *testing.T, done <-chan error) error {
		t.Helper()
		select {
		case err := <-done:
			return err
		case <-time.After(20 * time.Second):
			t.Fatal("download hung")
			return nil
		}
	}
	drained := func(t *testing.T) {
		eventually(t, "all storage RPCs terminate", func() bool { a, _, _, _ := probe.counts(); return a == 0 })
	}
	names := []string{"a.mp3", "b.mp3", "c.mp3", "d.mp3", "e.mp3", "f.mp3"}
	for _, tc := range []struct {
		name    string
		files   []string
		limit   uint32
		workers int
	}{
		{"SixFilesConcurrency3", names, 3, 3},
		{"TwoFilesConcurrency8", names[:2], 8, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			probe.reset(false)
			dir := t.TempDir()
			done := start(tc.files, tc.limit, dir)
			eventually(t, "expected workers active", func() bool { a, _, _, _ := probe.counts(); return a == tc.workers })
			time.Sleep(100 * time.Millisecond)
			_, peak, started, _ := probe.counts()
			if peak != tc.workers || started != tc.workers {
				t.Errorf("before release: peak=%d started=%d want=%d", peak, started, tc.workers)
			}
			close(probe.gate)
			if err := waitResult(t, done); err != nil {
				t.Fatal(err)
			}
			drained(t)
			_, peak, started, _ = probe.counts()
			if peak > tc.workers || started != len(tc.files) {
				t.Errorf("peak=%d started=%d", peak, started)
			}
			for _, name := range tc.files {
				data, err := os.ReadFile(filepath.Join(dir, name))
				if err != nil || !bytes.Equal(data, probe.data) {
					t.Errorf("corrupted %s: %v", name, err)
				}
			}
		})
	}
	t.Run("FileIntegritySHA256Sum", func(t *testing.T) {
		probe.reset(false)
		original := filepath.Join(root, "musics", "Local Elevator.mp3")
		data, err := os.ReadFile(original)
		if err != nil {
			t.Fatal(err)
		}
		probe.data = data
		defer func() { probe.data = bytes.Repeat([]byte("grpc-music-integrity\x00"), 10000) }()
		close(probe.gate)
		dir := t.TempDir()
		if err := waitResult(t, start([]string{"Local Elevator.mp3"}, 3, dir)); err != nil {
			t.Fatal(err)
		}
		drained(t)
		hashes, err := exec.Command("sha256sum", original, filepath.Join(dir, "Local Elevator.mp3")).CombinedOutput()
		if err != nil {
			t.Fatalf("sha256sum: %v: %s", err, hashes)
		}
		lines := strings.Split(strings.TrimSpace(string(hashes)), "\n")
		if len(lines) != 2 || strings.Fields(lines[0])[0] != strings.Fields(lines[1])[0] {
			t.Fatalf("hash mismatch:\n%s", hashes)
		}
		t.Logf("matching SHA-256: %s", strings.Fields(lines[0])[0])
	})
	t.Run("Concurrency9InvalidArgument", func(t *testing.T) {
		probe.reset(false)
		err := waitResult(t, start(names, 9, t.TempDir()))
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("got %v", err)
		}
		if _, _, started, _ := probe.counts(); started != 0 {
			t.Fatal("invalid request started storage RPCs")
		}
	})
	t.Run("MissingFileCancelsWorkers", func(t *testing.T) {
		probe.reset(true)
		dir := t.TempDir()
		done := start([]string{"a.mp3", "b.mp3", "missing.mp3"}, 3, dir)
		eventually(t, "three storage RPCs", func() bool { a, _, _, _ := probe.counts(); return a == 3 })
		close(probe.gate)
		if err := waitResult(t, done); status.Code(err) != codes.NotFound {
			t.Errorf("want NotFound, got %v", err)
		}
		drained(t)
		if _, _, _, canceled := probe.counts(); canceled != 2 {
			t.Errorf("canceled=%d want 2", canceled)
		}
		entries, _ := os.ReadDir(dir)
		if len(entries) != 0 {
			t.Errorf("left partial files: %v", entries)
		}
	})
	t.Run("CtrlCCancelsStorageRPCs", func(t *testing.T) {
		probe.reset(false)
		dir := t.TempDir()
		var output bytes.Buffer
		child := exec.Command(cli, "-addr", serviceAddr, "download", "-output", dir, "-nmax", "3", names[0], names[1], names[2])
		child.Stdout, child.Stderr = &output, &output
		if err := child.Start(); err != nil {
			t.Fatal(err)
		}
		defer child.Process.Kill()
		eventually(t, "CLI storage RPCs active", func() bool { a, _, _, _ := probe.counts(); return a == 3 })
		if err := child.Process.Signal(os.Interrupt); err != nil {
			t.Fatal(err)
		}
		done := make(chan error, 1)
		go func() { done <- child.Wait() }()
		if err := waitResult(t, done); err == nil {
			t.Error("interrupted CLI must exit nonzero")
		}
		if !strings.Contains(output.String(), "Canceled") {
			t.Errorf("missing cancellation error: %s", &output)
		}
		if strings.Contains(output.String(), "DATA RACE") {
			t.Errorf("CLI race: %s", &output)
		}
		drained(t)
		if _, _, _, canceled := probe.counts(); canceled != 3 {
			t.Errorf("canceled=%d want 3", canceled)
		}
	})
	t.Run("TwoCLIClientsIndependentPools", func(t *testing.T) {
		probe.reset(false)
		var children []*exec.Cmd
		var logs []*os.File
		for i := 0; i < 2; i++ {
			log, err := os.Create(filepath.Join(tmp, fmt.Sprintf("client%d.log", i)))
			if err != nil {
				t.Fatal(err)
			}
			defer log.Close()
			child := exec.Command(cli, "-addr", serviceAddr, "download", "-output", t.TempDir(), "-nmax", "3", names[0], names[1], names[2])
			child.Stdout, child.Stderr = log, log
			if err := child.Start(); err != nil {
				t.Fatal(err)
			}
			defer child.Process.Kill()
			children = append(children, child)
			logs = append(logs, log)
		}
		eventually(t, "two independent pools of three", func() bool { a, _, _, _ := probe.counts(); return a == 6 })
		close(probe.gate)
		for i, child := range children {
			done := make(chan error, 1)
			go func() { done <- child.Wait() }()
			if err := waitResult(t, done); err != nil {
				t.Errorf("client %d: %v", i, err)
			}
			data, _ := os.ReadFile(logs[i].Name())
			if bytes.Contains(data, []byte("DATA RACE")) {
				t.Errorf("client race: %s", data)
			}
		}
		drained(t)
	})
}
