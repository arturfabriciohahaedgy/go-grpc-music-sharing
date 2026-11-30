// =============================================================================
// GUIA DE ESTUDO — CLI cliente gRPC (cmd/cli/main.go)
// =============================================================================
//
// 1. PAPEL DESTE EXECUTÁVEL NA ARQUITETURA DO PROJETO:
//   Fluxo completo:
//     CLI (cmd/cli) ──gRPC──▶ download-service (:50052) ──gRPC──▶ music-storage-service (:50051)
//
//   O CLI é um CLIENTE gRPC puro (interface de linha de comando para o usuário):
//   - Não conhece o `music-storage-service` nem acessa `./musics/`.
//   - Consome os 4 RPCs do `DownloadService` (`proto/download.proto`) através do
//     stub gerado `pb.DownloadServiceClient` (`gen/download_grpc.pb.go`):
//       1) `cli list`                         → `GetCatalogue` (Unary RPC)
//       2) `cli download a.mp3`               → `DownloadMusic` (Server-Streaming, 1 arquivo)
//       3) `cli download a.mp3 b.mp3`         → `DownloadWithQueue` (Server-Streaming concorrente)
//       4) `cli download a.mp3 b.mp3 -linear` → `DownloadMultipleLinear` (Server-Streaming sequencial)
//
// 2. RESPONSABILIDADES PRINCIPAIS NESTE ARQUIVO:
//   - Parsing flexível de comandos/flags (`parseOptions`) e validação local de nomes (`validFilename`).
//   - Gravação segura em disco com arquivos temporários `.part` e renomeação atômica (`downloads`).
//   - Consumo de streams gRPC com cancelamento limpo via `context.Context` (`downloadMusic`,
//     `downloadMultipleMusicProgress`), propagando Ctrl+C (`SIGINT`/`SIGTERM`) e `-timeout`
//     pela rede até o servidor.
//   - A interface visual interativa de progresso fica separada em `cmd/cli/progress.go`.
// =============================================================================
package main

import (
	"context"       // Cancelamento (Ctrl+C) e deadlines (`-timeout`) propagados via gRPC
	"errors"        // Criação e inspeção de erros (`errors.Is`)
	"flag"          // Parsing tipado das flags (`-addr`, `-nmax`, `-timeout`, etc.)
	"fmt"           // Formatação de mensagens e empacotamento de erros (`%w`)
	"io"            // Define `io.EOF` (fim normal do stream gRPC), `io.ErrShortWrite` e `io.Discard`
	"os"            // Sistema de arquivos (`MkdirAll`, `CreateTemp`, `Rename`, `Remove`) e `os.Exit`
	"os/signal"     // Captura de sinais do sistema operacional (`signal.NotifyContext`)
	"path/filepath" // Manipulação de nomes/caminhos (`Base`, `Join`) independente de SO
	"strings"
	"syscall" // Sinal POSIX `SIGTERM` para encerramento gracioso
	"time"    // Duração do `-timeout` (`time.Duration`)
	"unicode" // Detecção de caracteres de controle na validação de nomes de arquivo

	// Stubs e mensagens gerados via `protoc` a partir de `proto/download.proto` e `proto/common.proto`.
	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"

	// Biblioteca oficial gRPC para Go (`google.golang.org/grpc` v1.85.0):
	"google.golang.org/grpc"                      // `NewClient`, `ServerStreamingClient`
	"google.golang.org/grpc/credentials/insecure" // Credenciais sem TLS (texto plano)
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

// =============================================================================
// PARSING DE LINHA DE COMANDO E VALIDAÇÃO DE ENTRADA
// =============================================================================

// options consolida o comando escolhido (`list` ou `download`) e todas as flags.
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
//
// Estudo: o pacote padrão `flag` do Go interrompe a leitura de flags assim que
// encontra o primeiro argumento posicional (ex.: `download`). Por isso, este laço
// pré-classifica manualmente o que é flag (`flags`) e o que é argumento posicional
// (`positional`), respeitando `--` (convenção POSIX para encerrar opções) e flags
// booleanas (`IsBoolFlag`) antes de delegar a conversão de tipos a `fs.Parse(flags)`.
func parseOptions(args []string) (options, error) {
	var opts options
	// `ContinueOnError` + `io.Discard` permitem retornar erros estruturados e testar
	// `parseOptions` diretamente em `cmd/cli/main_test.go` sem encerrar o processo.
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
		// Tudo após `--` é tratado literalmente como argumento posicional (útil para nomes iniciados por `-`).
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
		// Flags não-booleanas sem `=` (ex.: `-nmax 3`) consomem o próximo argumento como valor.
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
	// No contrato `proto/download.proto`, `max_concurrent` é `uint32`; impede overflow
	// ao converter `uint` (64 bits em sistemas 64-bit) para `uint32`.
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
		// Garante que cada nome seja seguro e não duplicado na mesma requisição.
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

// validFilename impede path traversal e nomes inválidos tanto na requisição quanto
// ao salvar no diretório `-output`: rejeita vazio, `.`, `..`, separadores de diretório
// (`/`, `\`, `:`), caracteres de controle e qualquer caminho com subdiretórios
// (`filepath.Base(name) != name`).
func validFilename(name string) bool {
	return name != "" && name != "." && name != ".." && filepath.Base(name) == name &&
		!strings.ContainsAny(name, "/\\:") && strings.IndexFunc(name, unicode.IsControl) < 0
}

// =============================================================================
// GERENCIAMENTO DE ARQUIVOS EM DISCO (TEMPORÁRIOS `.part` + RENOMEAÇÃO ATÔMICA)
// =============================================================================

// progressUpdate é o callback que desacopla o consumo gRPC (neste arquivo) da
// exibição de progresso na tela (`cmd/cli/progress.go`).
type progressUpdate func(name string, received int64, complete bool)

// partialFile rastreia um download ainda em andamento (arquivo temporário aberto + bytes gravados).
type partialFile struct {
	file     *os.File
	received int64
}

// downloads coordena a gravação em disco de 1 ou vários arquivos recebidos via stream gRPC:
//   - `files`: arquivos abertos em transferência (`.download-*.part`).
//   - `completed`: arquivos já fechados e movidos para o nome final.
//   - `requested`: conjunto de arquivos pedidos pelo usuário (impede o servidor de
//     gravar arquivos não solicitados no disco local).
type downloads struct {
	dir       string
	files     map[string]*partialFile
	completed map[string]bool
	requested map[string]bool
	update    progressUpdate
}

// newDownloads cria o diretório de destino (se ainda não existir) e registra a lista
// de arquivos autorizados para esta operação.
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

// cleanup é chamada via `defer` ao fim do download.
// Remove APENAS os arquivos parciais que ainda permaneceram em `d.files` (ex.: em caso
// de erro de rede ou Ctrl+C). Arquivos já concluídos foram retirados de `d.files` em
// `write` e permanecem intactos no diretório de destino.
func (d *downloads) cleanup() {
	for _, partial := range d.files {
		partial.file.Close()
		os.Remove(partial.file.Name())
	}
}

// write grava um chunk de bytes no arquivo temporário correspondente a `name` e,
// quando `complete == true`, fecha o temporário e o renomeia para o destino final.
//
// Padrão idiomático em Go (`os.CreateTemp` + `os.Rename`, segundo `pkg.go.dev/os`):
//   1. `os.CreateTemp(d.dir, ".download-*.part")` cria um arquivo exclusivo no MESMO
//      diretório de destino (permissão `0600`). Estar no mesmo diretório garante o mesmo
//      sistema de arquivos (evitando erro `EXDEV` no `os.Rename`) e isola execuções
//      concorrentes do CLI.
//   2. Ao finalizar (`complete`), fecha o arquivo antes de chamar `os.Rename`, garantindo
//      que o nome final `.mp3` só apareça no disco quando o arquivo estiver íntegro.
func (d *downloads) write(name string, data []byte, complete bool) error {
	// Defesa contra respostas inesperadas do servidor: só grava arquivos válidos,
	// previamente solicitados e ainda não finalizados.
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
		// Notifica a UI que o arquivo saiu do estado "queued" e iniciou a transferência.
		if d.update != nil {
			d.update(name, 0, false)
		}
	}
	n, err := partial.file.Write(data)
	partial.received += int64(n)
	if err != nil {
		return fmt.Errorf("write %q: %w", name, err)
	}
	// Contrato de `io.Writer`: se gravou menos bytes que `len(data)` sem erro, falha com `ErrShortWrite`.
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

// =============================================================================
// CONSUMO DOS RPCs SERVER-STREAMING DO `DownloadService`
// =============================================================================

// Single-file requests intentionally use DownloadMusic, rather than a pool.
//
// Estudo — ciclo de vida de um cliente Server-Streaming gRPC:
//  1. `context.WithCancel` + `defer cancel()`: segundo a documentação oficial do
//     `google.golang.org/grpc`, se abandonarmos um stream antes de receber `io.EOF`
//     (ex.: erro ao gravar no disco), cancelar o contexto garante a liberação dos
//     recursos do stream HTTP/2 e avisa o servidor para parar de enviar dados.
//  2. `client.DownloadMusic(ctx, req)`: no código gerado (`gen/download_grpc.pb.go`),
//     esse método abre o stream HTTP/2, envia 1 `DownloadRequest` e chama `CloseSend()`
//     automaticamente (lado cliente não envia mais nada).
//  3. Loop `stream.Recv()`: bloqueia aguardando cada `*pb.FileChunk` (até 64 KiB)
//     até o servidor encerrar o stream com `codes.OK`, o que faz `Recv()` retornar `io.EOF`.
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
		// `io.EOF` indica término bem-sucedido do stream de 1 arquivo; fecha e renomeia o `.part`.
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

// downloadMultipleMusicProgress consome tanto `DownloadMultipleLinear` (quando `-linear`)
// quanto `DownloadWithQueue` (padrão), pois ambos compartilham a mesma assinatura
// Protobuf: `MultipleDownloadRequest` → `stream MultipleFileChunk`.
//
// No modo concorrente (`DownloadWithQueue`), chunks de vários arquivos chegam
// INTERCALADOS neste único stream. O CLI demultiplexa cada mensagem usando
// `response.GetFilename()` (qual arquivo gravar) e `response.GetCompleted()`
// (quando finalizar e renomear aquele arquivo específico).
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
			// Validação de integridade do protocolo: mesmo com `io.EOF` (`codes.OK`),
			// exige que NENHUM `.part` esteja pendente e que TODOS os arquivos pedidos
			// tenham recebido seu marcador `Completed: true`.
			if len(d.files) != 0 || len(d.completed) != len(d.requested) {
				return errors.New("incomplete file transfers")
			}
			return nil
		}
		if err != nil {
			return err
		}
		// Nota: quando `Completed: true`, `response.GetChunk()` é `nil`; os getters
		// gerados pelo Protobuf (`GetChunk().GetData()`) são seguros contra `nil` e devolvem `nil`.
		if err := d.write(response.GetFilename(), response.GetChunk().GetData(), response.GetCompleted()); err != nil {
			return err
		}
	}
}

// downloadConcurrency calcula o limite efetivo de concorrência exibido na interface:
// 1 para arquivo único ou `-linear`; no modo fila, o menor valor entre `-nmax` e a
// quantidade de arquivos (espelhando o cap aplicado em `download-service`).
func (opts options) downloadConcurrency() int {
	if opts.linear || len(opts.filenames) <= 1 {
		return 1
	}
	return int(min(opts.nmax, uint(len(opts.filenames))))
}

// =============================================================================
// ORQUESTRAÇÃO PRINCIPAL (`run` e `main`): CONTEXTO, CONEXÃO gRPC E ROTEAMENTO
// =============================================================================

func run() error {
	opts, err := parseOptions(os.Args[1:])
	if errors.Is(err, flag.ErrHelp) {
		fmt.Print(usage)
		return nil
	}
	if err != nil {
		return err
	}

	// 1. PROPAGAÇÃO DE CANCELAMENTO POR SINAL DO SO (Ctrl+C / SIGTERM):
	// Segundo `pkg.go.dev/os/signal`, `NotifyContext` retorna um contexto cancelado
	// automaticamente ao receber `os.Interrupt` ou `SIGTERM`. No gRPC, cancelar esse
	// contexto envia o cancelamento pela rede ao `download-service`, que por sua vez
	// cancela os streams ativos no `music-storage-service`.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// 2. DEADLINE / TIMEOUT GLOBAL OPCIONAL (`-timeout`):
	// Segundo a documentação oficial de Deadlines do gRPC (`grpc.io`), por padrão um
	// RPC não tem prazo limite. Quando `opts.timeout > 0`, `context.WithTimeout` anexa
	// um deadline que o gRPC propaga pela rede; ao expirar, o RPC falha com `codes.DeadlineExceeded`.
	if opts.timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, opts.timeout)
		defer cancel()
	}

	// 3. CONEXÃO CLIENTE gRPC PARA O `download-service`:
	// `grpc.NewClient` cria o canal lógico `*grpc.ClientConn` sem fazer I/O imediato
	// (conexão lazy); `insecure.NewCredentials()` desativa TLS (texto plano).
	conn, err := grpc.NewClient(opts.addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		return fmt.Errorf("connect: %w", err)
	}
	defer conn.Close()

	// Cria o stub tipado gerado a partir de `proto/download.proto`.
	client := pb.NewDownloadServiceClient(conn)

	// 4. ROTEAMENTO DOS COMANDOS:
	// Comando `list` → RPC UNÁRIO (`GetCatalogue`: 1 requisição → 1 resposta com a lista completa).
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

	// Aviso informativo quando o usuário pede um `-nmax` válido (<= 8) porém maior
	// que o número de arquivos; valores fora de 2..8 são rejeitados pelo servidor.
	if !opts.linear && len(opts.filenames) > 1 && opts.nmax <= 8 && opts.nmax > uint(len(opts.filenames)) {
		fmt.Fprintf(os.Stderr, "Warning: -nmax %d exceeds %d files; download-service will cap its worker count to %d.\n", opts.nmax, len(opts.filenames), len(opts.filenames))
	}

	// Comando `download` → delega exibição/controle de terminal a `showDownloads` (`progress.go`),
	// passando a função de transferência gRPC apropriada:
	//   - 1 arquivo  → `DownloadMusic`
	//   - 2+ arquivos → `DownloadWithQueue` (ou `DownloadMultipleLinear` com `-linear`)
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

// Separar `run()` de `main()` é uma boa prática em Go: `os.Exit(1)` encerra o processo
// imediatamente sem executar funções `defer`; mantendo os `defer` dentro de `run()`,
// garantimos que `conn.Close()`, `stop()` e `cancel()` sempre rodem antes de sair.
func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "Error:", err)
		os.Exit(1)
	}
}
