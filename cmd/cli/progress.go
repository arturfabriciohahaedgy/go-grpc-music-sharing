package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/gdamore/tcell/v3"
	"golang.org/x/term"
)

type fileProgress struct {
	name     string
	received int64
	started  time.Time
	complete bool
}

type progressState struct {
	mu          sync.Mutex
	files       []fileProgress
	concurrency int // Effective worker limit, not the number currently active.
}

func newProgressState(names []string) *progressState {
	p := &progressState{concurrency: 1}
	for _, name := range names {
		p.files = append(p.files, fileProgress{name: name})
	}
	return p
}
func (p *progressState) update(name string, received int64, complete bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	for i := range p.files {
		if p.files[i].name == name {
			if p.files[i].started.IsZero() {
				p.files[i].started = time.Now()
			}
			p.files[i].received, p.files[i].complete = received, complete
			return
		}
	}
}
func (p *progressState) snapshot() []fileProgress {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]fileProgress(nil), p.files...)
}
func byteSize(n float64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	i := 0
	for n >= 1024 && i < len(units)-1 {
		n /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %s", n, units[i])
}
func progressLine(file fileProgress, frame int, now time.Time) string {
	const width = 18
	bar := strings.Repeat(" ", width)
	state := "queued"
	if file.complete {
		bar, state = strings.Repeat("#", width), "100% done"
	} else if !file.started.IsZero() {
		position := frame % (width - 2)
		bar = strings.Repeat(" ", position) + "###" + strings.Repeat(" ", width-position-3)
		elapsed := now.Sub(file.started).Seconds()
		if elapsed < 0.001 {
			elapsed = 0.001
		}
		state = fmt.Sprintf("%s/s (size unknown)", byteSize(float64(file.received)/elapsed))
	}
	return fmt.Sprintf("%s [%s] %s  %s", file.name, bar, byteSize(float64(file.received)), state)
}

func drawProgress(screen tcell.Screen, files []fileProgress, frame, offset int, finished bool, concurrency int) {
	screen.Clear()
	_, height := screen.Size()
	if finished {
		screen.PutStr(0, 0, fmt.Sprintf("Downloads complete | Concurrency: %d | Press q to quit | Up/Down scroll", concurrency))
		screen.PutStr(0, 1, "All files have been saved successfully.")
	} else {
		screen.PutStr(0, 0, fmt.Sprintf("Downloading music | Concurrency: %d | Ctrl+C cancels | Up/Down scroll", concurrency))
		screen.PutStr(0, 1, "File sizes are not supplied by the server; moving bars indicate activity.")
	}
	rows := max(1, height-3)
	for i := offset; i < len(files) && i-offset < rows; i++ {
		screen.PutStr(0, 2+i-offset, progressLine(files[i], frame, time.Now()))
	}
	if height > 2 {
		screen.PutStr(0, height-1, fmt.Sprintf("Showing %d-%d of %d files", offset+1, min(offset+rows, len(files)), len(files)))
	}
	screen.Show()
}

// The UI alone owns the screen. The RPC goroutine only updates mutex-protected
// state; a ticker coalesces chunk updates so rendering cannot throttle transfers.
func terminalDownloads(ctx context.Context, screen tcell.Screen, state *progressState, transfer func(context.Context, progressUpdate) error) error {
	defer screen.Fini()
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- transfer(ctx, state.update) }()
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	frame, offset := 0, 0
	finished := false
	contextDone := ctx.Done()
	drawProgress(screen, state.snapshot(), frame, offset, finished, state.concurrency)
	for {
		select {
		case err := <-done:
			if err != nil {
				return err
			}
			finished = true
			done = nil // Keep displaying the final bars until the user quits.
			if ctx.Err() != nil {
				return nil
			}
		case <-contextDone:
			if finished {
				return nil
			}
			contextDone = nil // Wait for the transfer to finish cleaning up.
		case event, ok := <-screen.EventQ():
			if !ok {
				if finished {
					return nil
				}
				cancel()
				return <-done
			}
			switch event := event.(type) {
			case *tcell.EventKey:
				switch event.Key() {
				case tcell.KeyCtrlC:
					if finished {
						return nil
					}
					cancel()
				case tcell.KeyRune:
					if finished && event.Str() == "q" {
						return nil
					}
				case tcell.KeyUp:
					offset--
				case tcell.KeyDown:
					offset++
				case tcell.KeyPgUp:
					offset -= 10
				case tcell.KeyPgDn:
					offset += 10
				}
			case *tcell.EventResize:
				screen.Sync()
			}
		case <-ticker.C:
			frame++
		}
		_, height := screen.Size()
		offset = max(0, min(offset, len(state.files)-max(1, height-3)))
		drawProgress(screen, state.snapshot(), frame, offset, finished, state.concurrency)
	}
}

func showDownloads(ctx context.Context, names []string, concurrency int, noUI bool, transfer func(context.Context, progressUpdate) error) error {
	state := newProgressState(names)
	state.concurrency = concurrency
	if !noUI && term.IsTerminal(int(os.Stdout.Fd())) && term.IsTerminal(int(os.Stdin.Fd())) {
		screen, err := tcell.NewScreen()
		if err == nil {
			err = screen.Init()
		}
		if err == nil {
			err = terminalDownloads(ctx, screen, state, transfer)
			// Fini restores the terminal before printing permanent results or errors.
			for _, file := range state.snapshot() {
				status := "not completed"
				if file.complete {
					status = "done"
				}
				fmt.Printf("%s: %s (%s)\n", file.name, status, byteSize(float64(file.received)))
			}
			return err
		}
		if screen != nil {
			screen.Fini()
		}
		fmt.Fprintf(os.Stderr, "Warning: terminal UI unavailable (%v); using plain progress.\n", err)
	}
	// Pipes and log files receive plain text without terminal escape sequences.
	// Print intermediate byte counts at most once a second per active file.
	last := make(map[string]time.Time)
	return transfer(ctx, func(name string, received int64, complete bool) {
		state.update(name, received, complete)
		now := time.Now()
		switch {
		case complete:
			fmt.Printf("Finished downloading: %s (%s)\n", name, byteSize(float64(received)))
		case last[name].IsZero():
			fmt.Printf("Started downloading: %s\n", name)
			last[name] = now
		case now.Sub(last[name]) >= time.Second:
			fmt.Printf("Downloading: %s (%s received)\n", name, byteSize(float64(received)))
			last[name] = now
		}
	})
}
