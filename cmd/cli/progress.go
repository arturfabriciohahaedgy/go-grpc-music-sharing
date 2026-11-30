// =============================================================================
// GUIA DE ESTUDO — Interface de Progresso do CLI (cmd/cli/progress.go)
// =============================================================================
//
// 1. PAPEL DESTE ARQUIVO NO CLI:
//   Faz parte do mesmo `package main` de `cmd/cli/main.go`, mas isola totalmente
//   a camada de exibição do protocolo gRPC. Ele NÃO importa `google.golang.org/grpc`
//   nem `pb`: recebe apenas uma função `transfer(ctx, update)` e exibe o andamento
//   dos downloads em dois modos:
//     - Modo TUI interativo (`github.com/gdamore/tcell/v3` v3.6.0): quando stdin e
//       stdout estão ligados a um terminal real e `-no-ui` não foi passado.
//     - Modo texto simples (fallback): quando a saída é redirecionada/pipe, quando
//       `-no-ui` é informado, ou se a inicialização do terminal falhar.
//
// 2. IMPACTO DO CONTRATO gRPC NA INTERFACE:
//   Como `FileChunk` (`proto/common.proto`) transporta apenas `bytes data` (sem
//   tamanho total do arquivo), a interface não calcula porcentagem durante o download:
//   exibe uma barra indeterminada de atividade + bytes recebidos + taxa média (B/s),
//   mostrando "100% done" somente após o marcador `complete == true`.
// =============================================================================
package main

import (
	"context" // Propagação de cancelamento entre teclado (Ctrl+C), sinais do SO e RPC gRPC
	"fmt"
	"os"
	"strings"
	"sync" // `sync.Mutex` para proteger o estado compartilhado entre goroutine de rede e UI
	"time" // `time.Ticker` (100 ms) para redesenhar a tela sem travar o stream gRPC

	"github.com/gdamore/tcell/v3" // Biblioteca de terminal baseada em células (v3 usa canal `EventQ()`)
	"golang.org/x/term"           // `IsTerminal`: detecta se stdin/stdout são terminais interativos (TTY)
)

// =============================================================================
// ESTADO COMPARTILHADO THREAD-SAFE (REDE gRPC ⇄ INTERFACE)
// =============================================================================

// fileProgress guarda os dados de exibição de um arquivo individual.
type fileProgress struct {
	name     string
	received int64     // Total acumulado de bytes já gravados no arquivo temporário
	started  time.Time // Momento do primeiro chunk recebido (zero enquanto está em "queued")
	complete bool
}

// progressState protege a lista de arquivos com `sync.Mutex` porque, no modo TUI,
// duas goroutines acessam esses dados concorrentemente:
//   - Goroutine de transferência gRPC: escreve via `update(...)` a cada chunk recebido.
//   - Goroutine da UI (`terminalDownloads`): lê via `snapshot()` a cada redesenho.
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

// update atualiza o progresso de um arquivo sob proteção de mutex.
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

// snapshot retorna uma cópia rasa independente de `p.files` sob mutex, permitindo
// desenhar a tela sem manter o lock travado (evita bloquear a goroutine do gRPC).
func (p *progressState) snapshot() []fileProgress {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]fileProgress(nil), p.files...)
}

// =============================================================================
// FORMATAÇÃO VISUAL (UNIDADES BINÁRIAS E BARRA DE ATIVIDADE)
// =============================================================================

// byteSize formata bytes em unidades binárias IEC (múltiplos de 1024: KiB, MiB, etc.).
func byteSize(n float64) string {
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	i := 0
	for n >= 1024 && i < len(units)-1 {
		n /= 1024
		i++
	}
	return fmt.Sprintf("%.1f %s", n, units[i])
}

// progressLine renderiza uma linha para o arquivo conforme seu estado:
//   - Ainda sem bytes (`started.IsZero()`): "queued" com barra vazia.
//   - Em transferência: bloco móvel "###" guiado por `frame` + taxa média (`received / elapsed`).
//   - Concluído (`complete`): barra cheia e "100% done".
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
		// Piso de 1 ms evita divisão por zero quando chunks chegam no mesmo milissegundo.
		if elapsed < 0.001 {
			elapsed = 0.001
		}
		state = fmt.Sprintf("%s/s (size unknown)", byteSize(float64(file.received)/elapsed))
	}
	return fmt.Sprintf("%s [%s] %s  %s", file.name, bar, byteSize(float64(file.received)), state)
}

// drawProgress limpa o buffer lógico da tela `tcell`, desenha cabeçalho, janela
// rolável de arquivos (`offset`), rodapé e envia o frame ao terminal (`screen.Show()`).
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

// =============================================================================
// LOOP DE EVENTOS DA TUI INTERATIVA (`tcell/v3`)
// =============================================================================

// The UI alone owns the screen. The RPC goroutine only updates mutex-protected
// state; a ticker coalesces chunk updates so rendering cannot throttle transfers.
//
// Estudo — coordenação concorrente neste loop `select`:
//   - `defer screen.Fini()`: segundo a documentação de `tcell/v3`, restaura o
//     terminal do modo raw para o modo normal em qualquer caminho de saída.
//   - A transferência gRPC roda em uma goroutine separada que devolve o resultado
//     final no canal `done` (buffer 1, para não bloquear ao terminar).
//   - Um `time.Ticker` de 100 ms agrupa atualizações visuais (10 FPS), impedindo
//     que o redesenho do terminal desacelere `stream.Recv()` na rede.
//   - No `tcell/v3`, `screen.EventQ()` expõe um canal Go nativo de eventos
//     (teclado e redimensionamento), permitindo multiplexá-lo no mesmo `select`
//     junto com `done`, `ctx.Done()` e `ticker.C`.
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
				// Em erro, sai imediatamente da TUI para restaurar o terminal e exibir a falha.
				return err
			}
			finished = true
			// Em Go, atribuir `nil` a um canal desativa esse `case` no `select` (nunca dispara novamente).
			done = nil // Keep displaying the final bars until the user quits.
			if ctx.Err() != nil {
				return nil
			}
		case <-contextDone:
			// Sinal externo (SIGTERM/timeout) cancelou o contexto.
			if finished {
				return nil
			}
			// Desativa este `case` e continua aguardando `<-done` para garantir que
			// `d.cleanup()` apague os arquivos `.part` antes de encerrar o programa.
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
					// Cancela `ctx`, propagando o cancelamento pelo stream gRPC até o servidor.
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
				// Segundo `pkg.go.dev/github.com/gdamore/tcell/v3`, `Sync()` força redesenho
				// completo após mudança de tamanho da janela do terminal.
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

// =============================================================================
// SELEÇÃO DE MODO (TUI INTERATIVA vs. TEXTO SIMPLES)
// =============================================================================

// showDownloads escolhe automaticamente entre a interface TUI e o modo texto:
//   - Usa `golang.org/x/term.IsTerminal` em `os.Stdout.Fd()` e `os.Stdin.Fd()` para
//     confirmar que ambos estão conectados a um terminal interativo (não a pipes/arquivos).
//   - Se `-no-ui` for usado, se houver redirecionamento, ou se `tcell` falhar ao iniciar,
//     cai para saída textual simples limitada a no máximo 1 linha por segundo por arquivo.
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
