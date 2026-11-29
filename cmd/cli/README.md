# Music CLI

Build from the repository root (or use `go run ./cmd/cli` in place of `./cli`):

```sh
go build -o cli ./cmd/cli
./cli list
./cli download 'Local Elevator.mp3'
./cli download 'Darkest Child.mp3' 'Deck the Halls B.mp3' 'Investigations.mp3'
./cli download -nmax 4 a.mp3 b.mp3 c.mp3 d.mp3 e.mp3
./cli download 'Darkest Child.mp3' 'Investigations.mp3' -linear
```

- `list` calls `GetCatalogue`.
- A single filename calls `DownloadMusic`.
- Multiple filenames call `DownloadWithQueue`, defaulting to `-nmax 2`.
- Multiple filenames with `-linear` call `DownloadMultipleLinear`.
- Options may appear before the command, between filenames, or at the end.
  Use `--` before filenames that begin with `-`.
- Queue concurrency is validated by the service (2–8). When a valid `-nmax`
  exceeds the number of files in a queue request, the CLI warns that the service
  will cap the worker count. Single-file and linear RPCs do not use a worker pool.
- Downloads go into `./downloaded_music/`, created in the working directory.
  `-output directory` overrides it.
- `-addr` defaults to `localhost:50052`. `-timeout` defaults to `0` (no deadline);
  for example, `-timeout 2m` applies a two-minute overall deadline.
- Ctrl+C cancels downloads and returns a nonzero exit status. RPC/file errors
  are printed to stderr. Incomplete temporary files are removed; completed files
  remain if another transfer fails. Each transfer has a private temporary file,
  so concurrent clients never share partial files.

## Progress display

Interactive Linux and Windows terminals use `github.com/gdamore/tcell/v3`.
The header shows the effective concurrency limit (1 for single/linear downloads,
otherwise the smaller of `-nmax` and the file count), including after completion.
Each requested file has a row with its name, activity bar, received bytes, and
average transfer rate; Up/Down and PageUp/PageDown scroll long lists. Queued
files are labelled until data arrives. After a successful download, the completed
bars stay visible with a **Press q to quit** message. Scrolling remains available;
press `q` or Ctrl+C to restore the terminal and print a permanent summary.
Failures restore the terminal immediately and print the error.

The protocol supplies no total file sizes: active bars are **indeterminate**, not
percentage estimates. Only successfully saved files show a full bar/100%.
Redirected output, `-no-ui`, and terminal initialization failures use plain text
progress instead of terminal escape codes. The program waits for all requested
files to finish unless interrupted or an error occurs.

## Tests

```sh
go test -race -count=3 -v ./cmd/cli
go vet ./cmd/cli
```

Tests cover command parsing and RPC selection, output-directory creation,
concurrency warnings, temporary-file cleanup after partial-stream errors,
incomplete streams, UI cancellation/restoration, file integrity via
`sha256sum`, and the original concurrency/cancellation scenarios:

- Six files with concurrency 3: never more than three active storage RPCs.
- Two files with concurrency 8: exactly two storage RPCs.
- Concurrency 9: `InvalidArgument`, without storage calls.
- Missing file: `NotFound` propagation and sibling worker cancellation.
- SIGINT to a real CLI subprocess: associated storage RPCs terminate.
- Two CLI subprocesses: independent pools of three active storage RPCs each.
- Race detection in the tests and real CLI/download-service subprocesses.

Worker checks run the real download service against an instrumented gRPC
storage fixture which holds requests open for deterministic assertions. The
service's `-addr`, `-port`, and `-listen-port` flags select ephemeral test
endpoints; no service source files on disk are changed and no running services
are stopped. Command-routing checks use a separate instrumented download-service
fixture. Tests require Go's race-detector toolchain, `sha256sum`, and the
repository's `musics/Local Elevator.mp3`.

The terminal UI has also been exercised in a real Linux pseudo-terminal with
production services and matching downloaded hashes. Windows amd64 is
cross-compiled, but Windows terminal runtime behavior has not been tested here.
