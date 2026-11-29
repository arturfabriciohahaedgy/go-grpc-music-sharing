# Compartilhamento de músicas com Go e gRPC

**Fluxo:** CLI → download-service → music-storage-service.

## 1. Instalação

Pré-requisitos:

- **Go 1.27.4 ou superior**, conforme o `go.mod`: [instalação do Go](https://go.dev/doc/install).
- **Protocol Buffers Compiler (`protoc`)**: [instalação](https://protobuf.dev/installation/). No Ubuntu/Debian: `sudo apt install protobuf-compiler`. No Windows: `winget install --id Google.Protobuf -e` (reabra o terminal depois para atualizar o `PATH`).
- Terminal Linux ou Windows para a interface interativa do CLI.

Na raiz do repositório, instale as dependências e os plugins de geração:

```sh
go mod download
go install google.golang.org/protobuf/cmd/protoc-gen-go@latest
go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@latest
```

Inclua o diretório `bin` do `GOPATH` no `PATH`. No Linux:

```sh
export PATH="$PATH:$(go env GOPATH)/bin"
```

No PowerShell:

```powershell
$env:Path += ";$(go env GOPATH)\bin"
```

Se você definiu `GOBIN`, adicione esse diretório ao `PATH` em vez de `GOPATH/bin`.

## 2. Processar os arquivos Protobuf

Os contratos ficam em `proto/`. Gere novamente os arquivos Go em `gen/` sempre que alterar um `.proto`:

```sh
protoc -I=proto --go_out=gen --go_opt=paths=source_relative --go-grpc_out=gen --go-grpc_opt=paths=source_relative proto/common.proto proto/musicstorage.proto proto/download.proto
```

No Linux, o comando equivalente está no script:

```sh
sh ./build.sh
```

O script **gera os arquivos Protobuf**, não os executáveis dos serviços.

## 3. Executar os serviços

Use terminais separados e execute os comandos a partir da raiz do projeto.

### Serviço de armazenamento

Coloque as músicas em `./musics/` e inicie:

```sh
go run ./cmd/music-storage-service
```

- Escuta na porta TCP **50051**.
- Lê os arquivos de `./musics/`, relativo ao diretório de execução.
- **Não possui flags de configuração**; a porta é fixa no código atual.

### Serviço de download

```sh
go run ./cmd/download-service
```

| Flag | Padrão | Função |
| --- | --- | --- |
| `-addr` | `localhost` | IP ou hostname do serviço de armazenamento. |
| `-port` | `50051` | Porta do serviço de armazenamento. |
| `-listen-port` | `50052` | Porta em que o serviço de download recebe conexões do CLI. |
| `-h`, `-help` | — | Exibe a ajuda. |

Exemplo com armazenamento remoto e porta de escuta personalizada:

```sh
go run ./cmd/download-service -addr 192.168.1.10 -port 50051 -listen-port 50052
```

**Atenção:** `-port` seleciona a porta do armazenamento remoto; não altera a porta em que o serviço de armazenamento escuta.

## 4. Usar o CLI

Com os dois serviços em execução:

```sh
# Listar músicas disponíveis
go run ./cmd/cli list

# Baixar um arquivo
go run ./cmd/cli download "Local Elevator.mp3"

# Baixar vários arquivos com até 2 downloads concorrentes (padrão)
go run ./cmd/cli download "Darkest Child.mp3" "Investigations.mp3" "Jingle Bells.mp3"

# Definir o limite de concorrência
go run ./cmd/cli download -nmax 3 "Darkest Child.mp3" "Investigations.mp3" "Jingle Bells.mp3"

# Baixar vários arquivos sequencialmente
go run ./cmd/cli download "Darkest Child.mp3" "Investigations.mp3" -linear

# Conectar a um serviço de download remoto
go run ./cmd/cli -addr 192.168.1.20:50052 list
```

| Flag | Padrão | Função |
| --- | --- | --- |
| `-addr` | `localhost:50052` | Endereço completo do serviço de download (`host:porta`). |
| `-nmax` | `2` | Limite de workers para múltiplos downloads: de **2 a 8**. |
| `-linear` | `false` | Usa o RPC sequencial para múltiplos arquivos. |
| `-output` | `downloaded_music` | Diretório de destino, criado automaticamente. |
| `-timeout` | `0` | Tempo máximo da operação, como `30s` ou `2m`; `0` desativa o limite. |
| `-no-ui` | `false` | Usa saída de texto, sem a interface interativa. |
| `-h`, `-help` | — | Exibe a ajuda. |
| `--` | — | Trata os argumentos seguintes literalmente, inclusive nomes iniciados por `-`. |

As flags podem aparecer antes ou depois dos nomes dos arquivos. Use aspas em nomes com espaços e informe apenas o nome do arquivo, sem diretórios.

- `list` usa `GetCatalogue`; um arquivo usa `DownloadMusic`; vários usam `DownloadWithQueue` ou, com `-linear`, `DownloadMultipleLinear`.
- Se o limite válido de concorrência superar o número de arquivos, o CLI avisa que o serviço reduzirá o número de workers. Downloads de um único arquivo ou sequenciais não usam esse pool.
- A interface mostra a concorrência configurada, os bytes recebidos e as barras de atividade. O protocolo não informa o tamanho total dos arquivos, portanto não há porcentagem durante a transferência.
- Após concluir, pressione **`q`** para sair. Use **Ctrl+C** para cancelar e **↑/↓** para rolar a lista. Com `-no-ui` ou saída redirecionada, o CLI encerra automaticamente.
- Falhas são exibidas no terminal; arquivos parciais são removidos. Arquivos já concluídos são preservados.

Os serviços usam gRPC **sem TLS ou autenticação**; execute em uma rede confiável.

## 5. Testes

```sh
go test -race ./...
go vet ./...
```

O detector de condições de corrida exige uma toolchain C compatível. Os testes de integridade do CLI também usam `sha256sum` e o arquivo `musics/Local Elevator.mp3`.
