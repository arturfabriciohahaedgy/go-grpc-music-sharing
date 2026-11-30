// =============================================================================
// GUIA DE ESTUDO — music-storage-service (cmd/music-storage-service/main.go)
// =============================================================================
//
// 1. PAPEL DESTE SERVIÇO NA ARQUITETURA DO PROJETO:
//   Fluxo completo:
//     CLI (cmd/cli) ──gRPC──▶ download-service (:50052) ──gRPC──▶ music-storage-service (:50051)
//
//   Este executável é a camada de armazenamento (SERVIDOR gRPC puro):
//   - É o ÚNICO serviço do sistema que acessa o disco local (pasta `./musics/`).
//   - Não conhece o CLI diretamente; responde apenas ao contrato `MusicStorage`
//     definido em `proto/musicstorage.proto` e gerado em `gen/musicstorage_grpc.pb.go`.
//
// 2. RPCs EXPOSTOS (ambos são Server-Streaming):
//   - `ListMusic(CatalogueRequest) returns (stream MusicFile)`:
//       lê o diretório `./musics/` e envia o nome de cada entrada uma por vez.
//   - `GetMusic(MusicRequest) returns (stream FileChunk)`:
//       abre o arquivo pedido em `./musics/` e envia os bytes fatiados em chunks
//       de até 64 KiB (`ChunkSize`).
//
// 3. POR QUE FATIAR EM CHUNKS DE 64 KiB?
//   - No `google.golang.org/grpc` (v1.85.0 em `go.mod`), o limite padrão por
//     mensagem recebida (`MaxRecvMsgSize`) é de 4 MiB (4.194.304 bytes).
//   - Medição real na pasta `./musics/`: 4 dos 10 MP3 ultrapassam 4 MiB
//     (`If I Had a Chicken.mp3`: 4.687.820 B; `Local Elevator.mp3`: 5.943.452 B;
//     `Darkest Child.mp3`: 7.769.900 B; `Deck the Halls B.mp3`: 8.626.772 B).
//   - Ler em blocos de 64 KiB mantém cada mensagem Protobuf bem abaixo de 4 MiB
//     e usa um buffer fixo de 64 KiB por transferência em vez de carregar o MP3
//     inteiro na memória RAM.
// =============================================================================
package main

import (
	"errors"        // Comparação segura na cadeia de erros (`errors.Is`)
	"io"            // Define `io.EOF` (fim de leitura do arquivo em `file.Read`)
	"log"           // Registro de inicialização e erros fatais
	"net"           // Abertura do socket TCP na porta 50051 (`net.Listen`)
	"os"            // Leitura de diretório (`os.ReadDir`), abertura de arquivos (`os.Open`) e `os.ErrNotExist`
	"path/filepath" // Montagem de caminhos compatível com Linux e Windows (`filepath.Join`)

	// Código Go gerado via `protoc` a partir de `proto/common.proto` e `proto/musicstorage.proto`.
	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"

	// Biblioteca oficial gRPC para Go (`google.golang.org/grpc`):
	"google.golang.org/grpc"        // Núcleo: `NewServer`, `ServerStreamingServer`
	"google.golang.org/grpc/codes"  // Códigos de status gRPC (`NotFound`, `Internal`)
	"google.golang.org/grpc/status" // Constrói erros gRPC estruturados (`status.Error`)
)

// =============================================================================
// IMPLEMENTAÇÃO DO SERVIDOR gRPC (`MusicStorage`)
// =============================================================================

// MusicStorage implementa a interface `pb.MusicStorageServer` (`gen/musicstorage_grpc.pb.go`).
// Em Go não há classes: esta struct não guarda estado interno, apenas embute o
// tipo base exigido pelo gRPC e associa os métodos `ListMusic` e `GetMusic`.
type MusicStorage struct {
	// Embedding POR VALOR exigido pelo código gerado do gRPC-Go para compatibilidade
	// futura (forward compatibility):
	//   - Satisfaz o método privado `mustEmbedUnimplementedMusicStorageServer()`.
	//   - Se novos RPCs forem adicionados a `proto/musicstorage.proto`, o servidor
	//     continua compilando e retorna `codes.Unimplemented` para os métodos novos.
	pb.UnimplementedMusicStorageServer
}

// ChunkSize define o tamanho máximo do buffer de leitura por chunk: 64 KiB (65.536 bytes).
// Diferente de `cmd/download-service/main.go` (onde a constante não é usada),
// AQUI é onde o fatiamento real dos arquivos MP3 acontece (ver `GetMusic`).
const ChunkSize = 64 * 1024

// =============================================================================
// RPC 1: `ListMusic` (Server-Streaming de nomes de arquivos do diretório)
// Contrato em `proto/musicstorage.proto`:
//   rpc ListMusic(CatalogueRequest) returns (stream MusicFile);
// =============================================================================

// ListMusic lê as entradas de `./musics` e envia cada nome como uma mensagem
// `*pb.MusicFile` no stream.
//
// Detalhes verificáveis:
//   - O primeiro parâmetro usa `_` porque `CatalogueRequest` é uma mensagem vazia (`proto/common.proto`).
//   - O caminho `./musics` é relativo ao diretório atual de execução (`pwd`), por isso
//     o serviço precisa ser iniciado a partir da raiz do repositório.
//   - Segundo a documentação de `os.ReadDir` (`pkg.go.dev/os`), as entradas já vêm
//     ordenadas alfabeticamente pelo nome do arquivo.
//   - Observação no código: o loop envia todas as entradas retornadas por `os.ReadDir`
//     sem filtrar subdiretórios (`file.IsDir()`).
func (s *MusicStorage) ListMusic(_ *pb.CatalogueRequest, stream grpc.ServerStreamingServer[pb.MusicFile]) error {
	files, err := os.ReadDir("./musics")
	if err != nil {
		// Retorna código gRPC padronizado `codes.Internal` (13) em vez de expor
		// detalhes internos do sistema de arquivos como erro genérico (`codes.Unknown`).
		return status.Error(
			codes.Internal,
			"could not read music directory",
		)
	}

	for _, file := range files {
		music := &pb.MusicFile{
			Filename: file.Name(),
		}

		// Envia um item do catálogo no stream HTTP/2. Se o cliente (`download-service`)
		// cancelar ou desconectar, `Send` retorna erro e interrompe o loop imediatamente.
		if err := stream.Send(music); err != nil {
			return err
		}
	}

	// Retornar `nil` encerra o stream com status `codes.OK` (0).
	// Do outro lado, `storageStream.Recv()` no `download-service` receberá `io.EOF`.
	return nil
}

// =============================================================================
// RPC 2: `GetMusic` (Server-Streaming de um arquivo MP3 em blocos de 64 KiB)
// Contrato em `proto/musicstorage.proto`:
//   rpc GetMusic(MusicRequest) returns (stream FileChunk);
// =============================================================================

// GetMusic abre o arquivo solicitado dentro de `musics/` e envia seu conteúdo em
// pedaços binários (`*pb.FileChunk`) até atingir o fim do arquivo.
//
// Nota sobre o protocolo: `FileChunk` (`proto/common.proto`) possui apenas o campo
// `bytes data = 1`, sem metadado de tamanho total do arquivo. Por isso o CLI exibe
// barras de atividade indeterminadas durante a transferência.
func (s *MusicStorage) GetMusic(req *pb.MusicRequest, stream grpc.ServerStreamingServer[pb.FileChunk]) error {

	// `GetFilename()` é um getter gerado pelo Protobuf seguro mesmo se `req == nil`.
	filename := req.GetFilename()

	// `filepath.Join` usa o separador do sistema operacional (`/` no Linux, `\` no Windows)
	// e chama `filepath.Clean` lexicalmente.
	// Nota de segurança verificável pela documentação de `path/filepath`: `filepath.Join`
	// sozinho NÃO bloqueia path traversal caso um cliente malicioso envie `../arquivo`;
	// neste projeto, a validação do nome de arquivo (`validFilename`) está implementada
	// no lado do CLI (`cmd/cli/main.go`), não neste servidor.
	path := filepath.Join("musics", filename)

	file, err := os.Open(path)
	// `os.Open` encapsula falhas em `*fs.PathError`; `errors.Is` percorre a cadeia
	// de erros para identificar corretamente `os.ErrNotExist` e responder `codes.NotFound` (5).
	if errors.Is(err, os.ErrNotExist) {
		return status.Error(codes.NotFound, "file not found")
	}
	if err != nil {
		return status.Error(codes.Internal, "could not open file")
	}
	// Garante o fechamento do descritor de arquivo em qualquer saída (sucesso, erro ou cancelamento).
	defer file.Close()

	// Aloca um único buffer reutilizável de 64 KiB para toda a leitura deste arquivo.
	buffer := make([]byte, ChunkSize)
	for {
		numberOfBytes, err := file.Read(buffer)

		// REGRA OFICIAL DE `io.Reader` (`pkg.go.dev/io`):
		// "Callers should always process the n > 0 bytes returned before considering the error err."
		// Uma chamada a `Read` pode legalmente retornar os últimos bytes (`numberOfBytes > 0`)
		// E `io.EOF` ao mesmo tempo. Se checássemos `io.EOF` antes de `numberOfBytes > 0`,
		// poderíamos descartar o último pedaço do arquivo.
		if numberOfBytes > 0 {
			chunk := &pb.FileChunk{
				// Fatia `[:numberOfBytes]` para enviar SOMENTE os bytes válidos lidos
				// (no último bloco do arquivo, `numberOfBytes` geralmente é menor que 64 KiB).
				// Reutilizar `buffer` na próxima iteração é seguro porque `stream.Send`
				// serializa a mensagem Protobuf antes de retornar.
				Data: buffer[:numberOfBytes],
			}

			if sendErr := stream.Send(chunk); sendErr != nil {
				// Se o cliente cancelar (ex.: Ctrl+C no CLI propagado pelo `download-service`),
				// `Send` falha, interrompendo a leitura do disco imediatamente.
				return sendErr
			}
		}

		// Fim normal da leitura do arquivo no disco; sai do loop para retornar `nil` (`codes.OK`).
		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return status.Error(codes.Internal, "file read failed")
		}
	}

	return nil
}

// =============================================================================
// PONTO DE ENTRADA (`main`): SOBE O SERVIDOR gRPC NA PORTA FIXA 50051
// =============================================================================

func main() {
	// Abre um socket TCP escutando em todas as interfaces locais na porta fixa 50051.
	// Diferente do `download-service`, este serviço não possui flags de configuração.
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatal(err)
	}

	// Cria o servidor gRPC com opções padrão (sem TLS / texto plano, limite padrão de
	// 4 MiB por mensagem recebida).
	server := grpc.NewServer()

	// Registra `MusicStorage` no servidor gRPC, vinculando os handlers aos métodos
	// `/music.MusicStorage/GetMusic` e `/music.MusicStorage/ListMusic` (`gen/musicstorage_grpc.pb.go`).
	pb.RegisterMusicStorageServer(server, &MusicStorage{})

	log.Println("Server listening on port 50051")

	// `Serve` bloqueia aceitando conexões TCP. Segundo `pkg.go.dev/google.golang.org/grpc`,
	// para cada conexão aceita o servidor cria um transporte HTTP/2 e goroutines que
	// leem as chamadas gRPC e invocam `ListMusic` / `GetMusic` concorrentemente
	// (permitindo vários streams paralelos sobre a mesma conexão TCP do `download-service`).
	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}
