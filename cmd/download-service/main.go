package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strconv"
	"sync"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const ChunkSize = 64 * 1024

type serviceConfig struct {
	storageAddr string
	storagePort int
	listenPort  int
}

func parseConfig(args []string, output io.Writer) (serviceConfig, error) {
	var cfg serviceConfig
	flags := flag.NewFlagSet("download-service", flag.ContinueOnError)
	flags.SetOutput(output)
	flags.StringVar(&cfg.storageAddr, "addr", "localhost", "Music-storage-service IP address or hostname")
	flags.IntVar(&cfg.storagePort, "port", 50051, "Music-storage-service port")
	flags.IntVar(&cfg.listenPort, "listen-port", 50052, "Download-service listening port")
	if err := flags.Parse(args); err != nil {
		return cfg, err
	}
	if flags.NArg() != 0 {
		return cfg, fmt.Errorf("unexpected arguments: %v", flags.Args())
	}
	if cfg.storageAddr == "" {
		return cfg, errors.New("addr must not be empty")
	}
	if cfg.storagePort < 1 || cfg.storagePort > 65535 {
		return cfg, errors.New("port must be between 1 and 65535")
	}
	if cfg.listenPort < 1 || cfg.listenPort > 65535 {
		return cfg, errors.New("listen-port must be between 1 and 65535")
	}
	return cfg, nil
}

func (cfg serviceConfig) storageTarget() string {
	return net.JoinHostPort(cfg.storageAddr, strconv.Itoa(cfg.storagePort))
}

type DownloadService struct {
	pb.UnimplementedDownloadServiceServer
	storageClient pb.MusicStorageClient
}

func worker(
	ctx context.Context,
	fileJobs <-chan string,
	chunkJobs chan<- *pb.MultipleFileChunk,
	storageClient pb.MusicStorageClient,
) error {
	for filename := range fileJobs {
		storageStream, err := storageClient.GetMusic(
			ctx,
			&pb.MusicRequest{
				Filename: filename,
			},
		)
		log.Printf("Ínicio de download: %s\n", filename)

		if err != nil {
			return err
		}

		for {
			chunk, err := storageStream.Recv()

			fileChunk := &pb.MultipleFileChunk{
				Filename:  filename,
				Completed: errors.Is(err, io.EOF),
			}

			if !fileChunk.Completed {
				if err != nil {
					return err
				}

				fileChunk.Chunk = chunk
			}

			select {
			case chunkJobs <- fileChunk:
			case <-ctx.Done():
				return ctx.Err()
			}

			if fileChunk.Completed {
				log.Printf("Fim de download: %s\n", filename)
				break
			}
		}
	}
	return nil
}

func (s *DownloadService) DownloadWithQueue(
	reqs *pb.MultipleDownloadRequest,
	stream grpc.ServerStreamingServer[pb.MultipleFileChunk],
) error {
	maxConcurrent := int(reqs.GetMaxConcurrent())

	if reqs.GetMaxConcurrent() > 8 || reqs.GetMaxConcurrent() <= 1 {
		return status.Error(codes.InvalidArgument, "número de downloads concorrentes não permitdo")
	}

	if maxConcurrent >= len(reqs.GetFilenames()) {
		maxConcurrent = len(reqs.GetFilenames())
	}

	fileJobs := make(chan string, len(reqs.GetFilenames()))
	chunkJobs := make(chan *pb.MultipleFileChunk, maxConcurrent)
	errChan := make(chan error, 1)

	for _, filename := range reqs.GetFilenames() {
		fileJobs <- filename
	}
	close(fileJobs)

	var wg sync.WaitGroup

	ctx, cancel := context.WithCancel(stream.Context())

	for i := 0; i < maxConcurrent; i++ {
		wg.Add(1)

		go func() {
			defer wg.Done()
			err := worker(ctx, fileJobs, chunkJobs, s.storageClient)

			if err != nil {
				select {
				case errChan <- err:
				default:
				}

				cancel()
			}
		}()
	}

	defer func() {
		cancel()
		wg.Wait()
	}()

	// impede deadlock
	go func() {
		wg.Wait()
		close(chunkJobs)
	}()

	for chunk := range chunkJobs {
		if err := stream.Send(chunk); err != nil {
			return err
		}
	}

	select {
	case err := <-errChan:
		return err
	default:
	}

	return nil
}

func (s *DownloadService) DownloadMultipleLinear(
	reqs *pb.MultipleDownloadRequest,
	stream grpc.ServerStreamingServer[pb.MultipleFileChunk],
) error {
	for _, filename := range reqs.GetFilenames() {
		storageStream, err := s.storageClient.GetMusic(
			stream.Context(),
			&pb.MusicRequest{
				Filename: filename,
			},
		)

		if err != nil {
			return err
		}
		log.Printf("Ínicio de download: %s\n", filename)

		for {
			chunk, err := storageStream.Recv()

			if errors.Is(err, io.EOF) {
				if err := stream.Send(&pb.MultipleFileChunk{
					Filename:  filename,
					Completed: true,
				}); err != nil {
					return err
				}
				log.Printf("Fim de download: %s\n", filename)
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

	return nil
}

func (s *DownloadService) GetCatalogue(ctx context.Context, req *pb.CatalogueRequest) (*pb.Catalogue, error) {
	storageStream, err := s.storageClient.ListMusic(ctx, req)
	if err != nil {
		return nil, err
	}

	catalogue := &pb.Catalogue{}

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
	log.Printf("Ínicio de download: %s\n", req.GetFilename())

	for {
		chunk, err := storageStream.Recv()

		if errors.Is(err, io.EOF) {
			log.Printf("Fim de download: %s\n", req.GetFilename())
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

func main() {
	cfg, err := parseConfig(os.Args[1:], os.Stderr)
	if errors.Is(err, flag.ErrHelp) {
		return
	}
	if err != nil {
		log.Fatal(err)
	}

	// client
	conn, err := grpc.NewClient(
		cfg.storageTarget(),
		grpc.WithTransportCredentials(
			insecure.NewCredentials(),
		),
	)
	if err != nil {
		log.Fatal(err)
	}
	defer conn.Close()

	storageClient := pb.NewMusicStorageClient(conn)

	downloadService := &DownloadService{
		storageClient: storageClient,
	}

	// server
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", cfg.listenPort))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterDownloadServiceServer(grpcServer, downloadService)
	log.Printf("server listening at %v; storage service at %s", lis.Addr(), cfg.storageTarget())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}
}
