// =============================================================================
// GUIA DE ESTUDO — download-service (cmd/download-service/main.go)
// =============================================================================
//
// 1. O QUE É gRPC (segundo a documentação oficial em grpc.io):
//   - gRPC é um framework de RPC (Remote Procedure Call): um programa cliente
//     chama métodos em outro processo/máquina como se fossem funções locais.
//   - Usa Protocol Buffers (proto3) como linguagem de contrato (IDL) e formato
//     binário de serialização. Os contratos deste projeto ficam em `proto/*.proto`
//     e o compilador `protoc` gera automaticamente o código Go em `gen/*.pb.go`.
//   - Roda sobre HTTP/2, que permite multiplexar vários fluxos (streams) na
//     mesma conexão TCP e oferece suporte nativo a streaming.
//
// 2. PAPEL DESTE SERVIÇO NA ARQUITETURA DO PROJETO:
//   Fluxo completo:
//     CLI (cmd/cli) ──gRPC──▶ download-service (:50052) ──gRPC──▶ music-storage-service (:50051)
//
//   Este executável atua com PAPEL DUPLO simultaneamente:
//   - É SERVIDOR gRPC para o CLI (implementa `DownloadService`, de `proto/download.proto`).
//   - É CLIENTE gRPC do armazenamento (consome `MusicStorage`, de `proto/musicstorage.proto`).
//
// 3. TIPOS DE RPC USADOS NESTE ARQUIVO (dos 4 definidos pela especificação gRPC):
//   - Unary RPC (1 requisição → 1 resposta):
//       `GetCatalogue`: recebe 1 `CatalogueRequest` e devolve 1 `Catalogue`.
//   - Server-Streaming RPC (1 requisição → fluxo de 0..N mensagens até encerrar):
//       `DownloadMusic`, `DownloadMultipleLinear`, `DownloadWithQueue` (neste servidor)
//       e `GetMusic`, `ListMusic` (chamados no `music-storage-service`).
//   (Os outros dois tipos do gRPC — Client-Streaming e Bidirectional-Streaming —
//   não são utilizados neste projeto.)
//
// 4. POR QUE USAR STREAMING EM CHUNKS PARA BAIXAR MÚSICAS?
//   - Na biblioteca `google.golang.org/grpc` (v1.85.0 no `go.mod`), o limite
//     padrão de recebimento por mensagem (`MaxRecvMsgSize`) é de 4 MiB
//     (4.194.304 bytes). Mensagens maiores falham com `codes.ResourceExhausted`.
//   - Medição real na pasta `./musics/` deste repositório: 4 dos 10 arquivos MP3
//     ultrapassam 4 MiB (ex.: `Deck the Halls B.mp3` tem 8.626.772 bytes e
//     `Darkest Child.mp3` tem 7.769.900 bytes).
//   - Por isso, o `music-storage-service` lê os arquivos em pedaços (chunks) de
//     até 64 KiB (65.536 bytes) e envia via streaming; este serviço repassa cada
//     chunk assim que chega, sem precisar acumular o arquivo inteiro na memória.
// =============================================================================
package main

import (
	"context" // Propagação de cancelamento e prazos (deadlines/timeouts) entre chamadas
	"errors"  // Criação e comparação segura de erros (`errors.Is`)
	"flag"    // Leitura de parâmetros de linha de comando (-addr, -port, -listen-port)
	"fmt"
	"io" // Define `io.EOF` (sinal padrão de fim normal de um stream gRPC) e `io.Writer`
	"log"
	"net" // Abertura de socket TCP (`net.Listen`) e formatação segura host:porta (`net.JoinHostPort`)
	"os"
	"strconv"
	"sync" // Sincronização de goroutines (`sync.WaitGroup`) no pool de workers

	// Código Go gerado automaticamente a partir de `proto/*.proto` via `protoc`:
	// contém as mensagens Protobuf, interfaces de cliente/servidor e stubs de rede.
	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"

	// Biblioteca oficial gRPC para Go (`google.golang.org/grpc` v1.85.0 no `go.mod`):
	"google.golang.org/grpc"                      // Núcleo: `NewClient`, `NewServer`, `ServerStreamingServer`
	"google.golang.org/grpc/codes"                // Códigos de status padronizados do gRPC (ex.: `InvalidArgument`)
	"google.golang.org/grpc/credentials/insecure" // Credenciais sem TLS (tráfego em texto plano)
	"google.golang.org/grpc/status"               // Converte código + mensagem em erro gRPC estruturado
)

// ChunkSize define o valor de 64 KiB (65.536 bytes).
// Observação verificável no código: esta constante NÃO é referenciada neste arquivo.
// Quem efetivamente fatia os arquivos MP3 em blocos de 64 KiB é o `music-storage-service`
// (`cmd/music-storage-service/main.go`, onde `make([]byte, ChunkSize)` lê do disco);
// o `download-service` apenas encaminha cada `*pb.FileChunk` já fatiado.
const ChunkSize = 64 * 1024

// =============================================================================
// CONFIGURAÇÃO VIA CLI (FLAGS DE INICIALIZAÇÃO)
// =============================================================================

// serviceConfig agrupa os parâmetros de rede do serviço:
//   - storageAddr/storagePort: onde encontrar o `music-storage-service` (lado cliente).
//   - listenPort: porta TCP onde este `download-service` escuta o CLI (lado servidor).
type serviceConfig struct {
	storageAddr string
	storagePort int
	listenPort  int
}

// parseConfig interpreta e valida os argumentos de linha de comando.
//
// Por que receber `args` e `output` e usar `flag.NewFlagSet` em vez de `flag.Parse()` global?
//   - Segundo a documentação do pacote padrão `flag`, `flag.ContinueOnError` faz
//     `Parse` retornar um `error` em vez de encerrar o processo (`os.Exit`).
//   - Isso permite testar todos os cenários válidos, inválidos e `-help` de forma
//     isolada em testes unitários (veja `cmd/download-service/main_test.go`, que
//     passa `args` simulados e `io.Discard` para silenciar a saída).
func parseConfig(args []string, output io.Writer) (serviceConfig, error) {
	var cfg serviceConfig
	flags := flag.NewFlagSet("download-service", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.storageAddr, "addr", "localhost", "Music-storage-service IP address or hostname")
	flags.IntVar(&cfg.storagePort, "port", 50051, "Music-storage-service port")
	flags.IntVar(&cfg.listenPort, "listen-port", 50052, "Download-service listening port")
	if err := flags.Parse(args); err != nil {
		// Se o usuário passar `-h` ou `-help`, `flag` retorna o erro sentinela `flag.ErrHelp`.
		return cfg, err
	}
	// Rejeita argumentos posicionais extras que não pertencem a nenhuma flag.
	if flags.NArg() != 0 {
		return cfg, fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	if cfg.storageAddr == "" {
		return cfg, errors.New("addr must not be empty")
	}
	// Portas TCP válidas ficam no intervalo de 1 a 65535 (inteiro sem sinal de 16 bits, excluindo 0).
	if cfg.storagePort < 1 || cfg.storagePort > 65535 {
		return cfg, errors.New("port must be between 1 and 65535")
	}
	if cfg.listenPort < 1 || cfg.listenPort > 65535 {
		return cfg, errors.New("listen-port must be between 1 and 65535")
	}
	return cfg, nil
}

// storageTarget monta o endereço `host:porta` para o `grpc.NewClient`.
// Segundo a documentação de `net.JoinHostPort`, quando o host contém `:` (caso
// de endereços IPv6 literais como `::1`), a função envolve o host em colchetes
// automaticamente (`[::1]:42134`), evitando ambiguidade com o separador de porta.
func (cfg serviceConfig) storageTarget() string {
	return net.JoinHostPort(cfg.storageAddr, strconv.Itoa(cfg.storagePort))
}

// =============================================================================
// IMPLEMENTAÇÃO DO SERVIDOR gRPC (`DownloadService`)
// =============================================================================

// DownloadService implementa a interface `pb.DownloadServiceServer` gerada em
// `gen/download_grpc.pb.go` a partir de `proto/download.proto`.
type DownloadService struct {
	// Embedding POR VALOR exigido pelo código gerado do gRPC-Go para compatibilidade
	// futura (forward compatibility):
	//   - A interface `pb.DownloadServiceServer` possui um método privado marcador
	//     (`mustEmbedUnimplementedDownloadServiceServer`), satisfeito por este tipo.
	//   - Se novos RPCs forem adicionados ao `.proto` no futuro, este serviço continua
	//     compilando e responde automaticamente `codes.Unimplemented` para os métodos
	//     ainda não implementados (ver `gen/download_grpc.pb.go`).
	//   - Deve ser embutido por valor (não ponteiro) para evitar panic de ponteiro nulo.
	pb.UnimplementedDownloadServiceServer

	// Stub cliente gerado para falar com o `music-storage-service`.
	// Segundo a documentação oficial do `google.golang.org/grpc`, o `*grpc.ClientConn`
	// subjacente é seguro para uso concorrente por múltiplas goroutines — por isso
	// todas as requisições e workers compartilham este único `storageClient`.
	storageClient pb.MusicStorageClient
}

// =============================================================================
// WORKER CONCORRENTE (USADO POR `DownloadWithQueue`)
// =============================================================================

// worker executa em uma goroutine dedicada dentro do pool de `DownloadWithQueue`.
//
// Assinatura com canais direcionais do Go (segurança em tempo de compilação):
//   - `fileJobs <-chan string`: canal SOMENTE LEITURA de onde o worker retira nomes de músicas.
//   - `chunkJobs chan<- *pb.MultipleFileChunk`: canal SOMENTE ESCRITA onde o worker envia
//     os pedaços baixados para a goroutine principal encaminhar ao CLI.
//
// Ciclo de vida: consome arquivos até `fileJobs` ser fechado e esvaziado, até ocorrer
// um erro, ou até `ctx` ser cancelado.
func worker(
	ctx context.Context,
	fileJobs <-chan string,
	chunkJobs chan<- *pb.MultipleFileChunk,
	storageClient pb.MusicStorageClient,
) error {
	// `range` em um canal lê itens em loop até o canal ser fechado (`close(fileJobs)`).
	// Como vários workers leem do mesmo `fileJobs`, o runtime do Go distribui cada
	// nome de arquivo para exatamente um worker livre (padrão fila de trabalho / Fan-Out).
	for filename := range fileJobs {
		// Abre um RPC Server-Streaming (`GetMusic`) contra o `music-storage-service`.
		// Passar `ctx` vincula este stream ao cancelamento do pool: se o CLI desconectar
		// ou outro worker falhar, o gRPC aborta esta chamada automaticamente.
		storageStream, err := storageClient.GetMusic(
			ctx,
			&pb.MusicRequest{
				Filename: filename,
			},
		)

		if err != nil {
			return err
		}

		// Lê todos os chunks deste arquivo até o servidor encerrar o stream com `io.EOF`.
		for {
			// `Recv()` bloqueia até chegar a próxima mensagem `*pb.FileChunk` ou o fim do stream.
			chunk, err := storageStream.Recv()

			// Na documentação do `google.golang.org/grpc` (`ClientStream.RecvMsg`),
			// `io.EOF` NÃO é uma falha: indica que o servidor terminou de enviar todas
			// as mensagens e fechou o stream com status `OK`.
			//
			// Como vários arquivos trafegam intercalados no mesmo stream de saída até o CLI,
			// cada pacote carrega `Filename` e `Completed`. Quando `io.EOF` chega, enviamos
			// uma mensagem final com `Completed: true` e `Chunk: nil` para o CLI saber que
			// pode fechar e renomear o arquivo temporário `.part` daquela música (`cmd/cli/main.go`).
			fileChunk := &pb.MultipleFileChunk{
				Filename:  filename,
				Completed: errors.Is(err, io.EOF),
			}

			if !fileChunk.Completed {
				if err != nil {
					// Qualquer erro diferente de `io.EOF` é uma falha real do RPC ou transporte
					// (ex.: `codes.NotFound` se o arquivo não existir em `./musics/`,
					// `codes.Canceled` ou `codes.Unavailable`).
					return err
				}

				fileChunk.Chunk = chunk
			}

			// Envia o chunk para a goroutine principal usando `select` com `ctx.Done()`:
			// Se o cliente desconectar ou outro worker cancelar o contexto enquanto o
			// buffer de `chunkJobs` estiver cheio, o `case <-ctx.Done()` evita que este
			// worker fique bloqueado para sempre (impedindo deadlock e vazamento de goroutine).
			select {
			case chunkJobs <- fileChunk:
			case <-ctx.Done():
				return ctx.Err()
			}

			// Terminou este arquivo; sai do loop interno para pegar o próximo `filename` em `fileJobs`.
			if fileChunk.Completed {
				break
			}
		}
	}
	return nil
}

// =============================================================================
// RPC 1: `DownloadWithQueue` (Server-Streaming com downloads concorrentes)
// Contrato em `proto/download.proto`:
//   rpc DownloadWithQueue(MultipleDownloadRequest) returns (stream MultipleFileChunk);
// =============================================================================

// DownloadWithQueue baixa múltiplos arquivos em paralelo do `music-storage-service`
// usando um pool limitado de workers (entre 2 e 8) e envia os chunks intercalados
// ao CLI através de um único stream gRPC de resposta.
//
// REGRA CRÍTICA DE CONCORRÊNCIA DO gRPC-GO (fonte: `pkg.go.dev/google.golang.org/grpc`):
//   Chamar `stream.Send()` / `SendMsg()` concorrentemente a partir de várias goroutines
//   no MESMO stream NÃO é seguro (pode causar data race ou corrupção de frames).
//
// SOLUÇÃO ARQUITETURAL ADOTADA AQUI (Fan-Out / Fan-In):
//   - Fan-Out: `maxConcurrent` workers baixam arquivos em paralelo (cada um abre seu
//     próprio stream `GetMusic` sobre a conexão HTTP/2 compartilhada com o storage).
//   - Fan-In: todos os workers despejam `*pb.MultipleFileChunk` no canal `chunkJobs`.
//   - Escrita serializada: SOMENTE esta goroutine principal lê `chunkJobs` e chama
//     `stream.Send(chunk)`, respeitando a regra de segurança do `ServerStream`.
func (s *DownloadService) DownloadWithQueue(
	reqs *pb.MultipleDownloadRequest,
	// `grpc.ServerStreamingServer[T]` é a interface genérica introduzida no gRPC-Go
	// para handlers Server-Streaming (fornece `Send(*T) error` e `Context() context.Context`).
	stream grpc.ServerStreamingServer[pb.MultipleFileChunk],
) error {
	maxConcurrent := int(reqs.GetMaxConcurrent())

	// Valida a regra de negócio: o pool concorrente exige de 2 a 8 workers.
	// `status.Error(codes.InvalidArgument, ...)` devolve um erro gRPC estruturado
	// com código padronizado `InvalidArgument` (3). Se retornássemos um erro Go comum
	// (`errors.New`), o gRPC o converteria automaticamente em `codes.Unknown` (2).
	if reqs.GetMaxConcurrent() > 8 || reqs.GetMaxConcurrent() <= 1 {
		return status.Error(codes.InvalidArgument, "número de downloads concorrentes não permitdo")
	}

	// Otimização: não cria mais workers do que arquivos solicitados.
	// Ex.: se o CLI pedir 2 arquivos com `-nmax 5`, apenas 2 workers são iniciados.
	if maxConcurrent >= len(reqs.GetFilenames()) {
		maxConcurrent = len(reqs.GetFilenames())
	}

	// Canais de coordenação:
	//   - `fileJobs`: fila com capacidade igual ao total de arquivos (permite enfileirar
	//     tudo sem bloquear e fechar o canal imediatamente).
	//   - `chunkJobs`: buffer de saída com tamanho `maxConcurrent` (contrapressão / backpressure
	//     limitada: evita acumular chunks indefinidamente em RAM se o CLI ler devagar).
	//   - `errChan`: buffer de tamanho 1 para capturar o primeiro erro de qualquer worker.
	fileJobs := make(chan string, len(reqs.GetFilenames()))
	chunkJobs := make(chan *pb.MultipleFileChunk, maxConcurrent)
	errChan := make(chan error, 1)

	// Carrega todos os nomes na fila e fecha `fileJobs` para sinalizar aos workers
	// que não haverá novos itens além dos já enfileirados.
	for _, filename := range reqs.GetFilenames() {
		fileJobs <- filename
	}
	close(fileJobs)

	var wg sync.WaitGroup

	// Deriva um contexto cancelável a partir de `stream.Context()`.
	// `stream.Context()` é cancelado automaticamente pelo gRPC se o CLI encerrar a
	// chamada, atingir timeout ou perder a conexão. Com `WithCancel`, também podemos
	// cancelar todos os workers localmente assim que o primeiro falhar (fail-fast).
	ctx, cancel := context.WithCancel(stream.Context())

	// Inicia exatamente `maxConcurrent` goroutines trabalhadoras (Fan-Out).
	for i := 0; i < maxConcurrent; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			err := worker(ctx, fileJobs, chunkJobs, s.storageClient)

			if err != nil {
				// Envio não-bloqueante para `errChan`: se outro worker já registrou o
				// primeiro erro (buffer cheio), o ramo `default` descarta os subsequentes
				// sem travar esta goroutine.
				select {
				case errChan <- err:
				default:
				}

				// Propaga o cancelamento para interromper imediatamente os demais workers.
				cancel()
			}
		}()
	}

	// Garantia de limpeza em QUALQUER caminho de saída (inclusive erro em `stream.Send`):
	// `cancel()` desperta workers bloqueados e `wg.Wait()` garante que nenhuma goroutine
	// continue rodando após o término do handler RPC.
	defer func() {
		cancel()
		wg.Wait()
	}()

	// Goroutine coordenadora de fechamento (impede deadlock):
	// O loop `for chunk := range chunkJobs` abaixo só termina quando `chunkJobs` for
	// fechado. Como quem escreve nele são os workers, esperamos todos terminarem
	// (`wg.Wait()`) em paralelo para então fechar `chunkJobs` com segurança.
	go func() {
		wg.Wait()
		close(chunkJobs)
	}()

	// ÚNICA goroutine que chama `stream.Send` (Fan-In serializado).
	// Enquanto houver chunks de qualquer worker, encaminha cada um ao CLI pela rede.
	// Nota: o gRPC garante ordem de entrega dentro de um mesmo stream; assim, os chunks
	// de um mesmo arquivo chegam em ordem entre si, mas arquivos diferentes podem chegar
	// intercalados.
	for chunk := range chunkJobs {
		if err := stream.Send(chunk); err != nil {
			// Ex.: CLI cancelou (Ctrl+C) ou a conexão caiu. O `defer` cancelará os workers.
			return err
		}
	}

	// Após esvaziar `chunkJobs`, verifica sem bloquear se algum worker terminou com erro.
	// Se sim, encerra o RPC propagando esse erro ao CLI (em vez de reportar sucesso `OK`).
	select {
	case err := <-errChan:
		return err
	default:
	}

	// Retornar `nil` em um handler Server-Streaming sinaliza ao gRPC para encerrar o
	// stream com status `codes.OK` (0). No lado do CLI, o próximo `stream.Recv()` receberá `io.EOF`.
	return nil
}

// =============================================================================
// RPC 2: `DownloadMultipleLinear` (Server-Streaming sequencial, 1 arquivo por vez)
// Contrato em `proto/download.proto`:
//   rpc DownloadMultipleLinear(MultipleDownloadRequest) returns (stream MultipleFileChunk);
// =============================================================================

// DownloadMultipleLinear baixa os arquivos solicitados estritamente em sequência
// (um após o outro), sem pool de workers e ignorando o campo `MaxConcurrent`.
// Acionado pelo CLI quando o usuário informa a flag `-linear` (`cmd/cli/main.go`).
func (s *DownloadService) DownloadMultipleLinear(
	reqs *pb.MultipleDownloadRequest,
	stream grpc.ServerStreamingServer[pb.MultipleFileChunk],
) error {
	for _, filename := range reqs.GetFilenames() {
		// Usa `stream.Context()` diretamente: cancelamentos/timeouts do CLI são
		// propagados automaticamente para o `music-storage-service`.
		storageStream, err := s.storageClient.GetMusic(
			stream.Context(),
			&pb.MusicRequest{
				Filename: filename,
			},
		)

		if err != nil {
			return err
		}

		// Lê e repassa todos os chunks do arquivo atual antes de iniciar o próximo.
		for {
			chunk, err := storageStream.Recv()

			// `io.EOF` indica fim bem-sucedido deste arquivo no `music-storage-service`.
			// Envia o marcador `Completed: true` ao CLI e avança para o próximo arquivo.
			if errors.Is(err, io.EOF) {
				if err := stream.Send(&pb.MultipleFileChunk{
					Filename:  filename,
					Completed: true,
				}); err != nil {
					return err
				}
				break

			}

			if err != nil {
				return err
			}
			if err := stream.Send(&pb.MultipleFileChunk{
				Filename:  filename,
				Chunk:     chunk,
				Completed: false,
			}); err != nil {
				return err
			}
		}
	}

	// Todos os arquivos foram transferidos; encerra o stream com status `codes.OK`.
	return nil
}

// =============================================================================
// RPC 3: `GetCatalogue` (Unary RPC que agrega um Server-Streaming interno)
// Contrato em `proto/download.proto`:
//   rpc GetCatalogue(CatalogueRequest) returns (Catalogue);
// Contrato interno em `proto/musicstorage.proto`:
//   rpc ListMusic(CatalogueRequest) returns (stream MusicFile);
// =============================================================================

// GetCatalogue demonstra uma tradução de padrões RPC:
//   - Para o CLI (externamente), é um RPC UNÁRIO (1 pedido → 1 resposta com toda a lista).
//   - Para o `music-storage-service` (internamente), `ListMusic` é SERVER-STREAMING
//     (envia um `MusicFile` por vez a partir da pasta `./musics`).
//
// Observe a diferença de assinatura em Go: métodos unários recebem `ctx context.Context`
// explicitamente como primeiro parâmetro e retornam `(*Resposta, error)`.
func (s *DownloadService) GetCatalogue(ctx context.Context, req *pb.CatalogueRequest) (*pb.Catalogue, error) {
	storageStream, err := s.storageClient.ListMusic(ctx, req)
	if err != nil {
		return nil, err
	}

	catalogue := &pb.Catalogue{}

	// Consome o stream inteiro do armazenamento, acumulando cada música na lista
	// até receber `io.EOF`, e só então devolve a resposta unária completa ao CLI.
	for {
		music, err := storageStream.Recv()

		if errors.Is(err, io.EOF) {
			return catalogue, nil
		}

		if err != nil {
			return nil, err
		}

		catalogue.Files = append(catalogue.Files, music)
	}
}

// =============================================================================
// RPC 4: `DownloadMusic` (Server-Streaming proxy direto para 1 arquivo)
// Contrato em `proto/download.proto`:
//   rpc DownloadMusic(DownloadRequest) returns (stream FileChunk);
// =============================================================================

// DownloadMusic repassa diretamente o stream de um único arquivo do
// `music-storage-service` para o CLI (proxy / pass-through).
// Como o stream inteiro pertence a apenas um arquivo, envia `*pb.FileChunk` puro,
// sem precisar do envelope `MultipleFileChunk` (`Filename` / `Completed`): o próprio
// encerramento do stream (`return nil` → `io.EOF` no CLI) marca o fim do arquivo.
func (s *DownloadService) DownloadMusic(req *pb.DownloadRequest, stream grpc.ServerStreamingServer[pb.FileChunk]) error {
	storageStream, err := s.storageClient.GetMusic(
		stream.Context(),
		&pb.MusicRequest{
			Filename: req.GetFilename(),
		},
	)
	if err != nil {
		return err
	}

	for {
		chunk, err := storageStream.Recv()

		if errors.Is(err, io.EOF) {
			return nil
		}

		if err != nil {
			return err
		}

		if err := stream.Send(chunk); err != nil {
			return err
		}
	}
}

// =============================================================================
// PONTO DE ENTRADA (`main`): INICIALIZA CLIENTE gRPC + SERVIDOR gRPC
// =============================================================================

func main() {
	// 1. Lê e valida as flags de linha de comando (`-addr`, `-port`, `-listen-port`).
	cfg, err := parseConfig(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		// Usuário pediu `-h`/`-help`: encerra com código de saída 0 (sem erro).
		return
	}
	if err != nil {
		log.Fatal(err)
	}

	// 2. LADO CLIENTE: cria o canal lógico (`*grpc.ClientConn`) para o `music-storage-service`.
	//
	// Fatos importantes da documentação oficial (`pkg.go.dev/google.golang.org/grpc`):
	//   - `grpc.NewClient` NÃO realiza I/O de rede imediatamente (conexão lazy): a conexão
	//     TCP/HTTP/2 só é aberta quando o primeiro RPC for invocado (ou via `Connect()`).
	//     Por isso, este serviço consegue iniciar mesmo antes do `music-storage-service` subir.
	//   - `insecure.NewCredentials()` desativa TLS (comunicação sem criptografia), adequado
	//     apenas a ambientes locais ou redes confiáveis.
	conn, err := grpc.NewClient(
		cfg.storageTarget(),
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)
	if err != nil {
		log.Fatal(err)
	}
	// Garante fechamento de conexões/recursos subjacentes ao encerrar `main()`.
	defer conn.Close()

	// Encapsula o canal `conn` no stub tipado gerado a partir de `proto/musicstorage.proto`.
	storageClient := pb.NewMusicStorageClient(conn)

	// Injeta o cliente do storage na struct que implementará o servidor de downloads.
	downloadService := &DownloadService{
		storageClient: storageClient,
	}

	// 3. LADO SERVIDOR: abre o socket TCP e registra o serviço gRPC para atender o CLI.
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.listenPort))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}

	// Cria uma instância de servidor gRPC com opções padrão (sem TLS, limite padrão
	// de 4 MiB por mensagem recebida, sem interceptors).
	grpcServer := grpc.NewServer()

	// Registra `downloadService` no roteador do servidor gRPC, ligando os 4 métodos
	// aos nomes completos de RPC definidos em `gen/download_grpc.pb.go`
	// (ex.: `/music.DownloadService/DownloadWithQueue`).
	pb.RegisterDownloadServiceServer(grpcServer, downloadService)
	log.Printf("server listening at %v; storage service at %s", lis.Addr(), cfg.storageTarget())

	// `Serve` bloqueia indefinidamente aceitando conexões TCP em `lis`.
	// Segundo a documentação de `(*grpc.Server).Serve`, para cada conexão recebida
	// o servidor cria um transporte HTTP/2 e goroutines de atendimento que leem as
	// requisições gRPC e despacham cada chamada para os handlers registrados acima.
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
