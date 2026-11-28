package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"sync"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const ChunkSize = 64 * 1024

var (
	port = flag.Int("port", 50052, "The server port")
)

type DownloadService struct {
	pb.UnimplementedDownloadServiceServer
	storageClient pb.MusicStorageClient
}

// SayHello implements helloworld.GreeterServer
// func (s *server) SayHello(_ context.Context, in *pb.HelloRequest) (*pb.HelloReply, error) {
// 	log.Printf("Received: %v", in.GetName())
// 	return &pb.HelloReply{Message: "Hello " + in.GetName() + " \"" + in.GetNickname() + "\"" + " " + in.GetLastName(), Punctuation: "!"}, nil
// }

func worker(
	ctx context.Context,
	fileJobs <-chan string,
	chunkJobs chan<- *pb.MultipleFileChunk,
	storageClient pb.MusicStorageClient,
) error {
	// defer wg.Done()

	for filename := range fileJobs {
		storageStream, err := storageClient.GetMusic(
			ctx,
			&pb.MusicRequest{
				Filename: filename,
			},
		)

		if err != nil {
			return err
		}

		for {
			chunk, err := storageStream.Recv()

			fileChunk := &pb.MultipleFileChunk{
				Filename:  filename,
				Completed: errors.Is(err, io.EOF),
				// Chunk:     chunk,
				// Completed: false,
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
				break
			}
			// if err := stream.Send(&pb.MultipleFileChunk{
			// 	Filename:  filename,
			// 	Chunk:     chunk,
			// 	Completed: false,
			// }); err != nil {
			// 	return err
			// }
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

	// for _, job := range fileJobs {
	// 	wg.Add(1)
	// 	go worker(ctx, filename, chunkJobs, &wg)
	// }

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

	// for _, filename := range jobs

	// for _, filename := range reqs.GetFilenames() {
	// 	storageStream, err := s.storageClient.GetMusic(
	// 		stream.Context(),
	// 		&pb.MusicRequest{
	// 			Filename: filename,
	// 		},
	// 	)

	// 	if err != nil {
	// 		return err
	// 	}

	// 	for {
	// 		chunk, err := storageStream.Recv()

	// 		if errors.Is(err, io.EOF) {
	// 			if err := stream.Send(&pb.MultipleFileChunk{
	// 				Filename:  filename,
	// 				Completed: true,
	// 			}); err != nil {
	// 				return err
	// 			}
	// 			break

	// 		}

	// 		if err != nil {
	// 			return err
	// 		}
	// 		if err := stream.Send(&pb.MultipleFileChunk{
	// 			Filename:  filename,
	// 			Chunk:     chunk,
	// 			Completed: false,
	// 		}); err != nil {
	// 			return err
	// 		}
	// 	}
	// }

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

		for {
			chunk, err := storageStream.Recv()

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

func main() {
	// client
	conn, err := grpc.NewClient(
		"localhost:50051",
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
	lis, err := net.Listen("tcp", fmt.Sprintf(":%d", *port))
	if err != nil {
		log.Fatalf("failed to listen: %v", err)
	}
	grpcServer := grpc.NewServer()
	pb.RegisterDownloadServiceServer(grpcServer, downloadService)
	log.Printf("server listening at %v", lis.Addr())
	if err := grpcServer.Serve(lis); err != nil {
		log.Fatalf("failed to serve: %v", err)
	}

	// ctx, cancel := context.WithCancel(context.Background())
	// defer cancel()

}
