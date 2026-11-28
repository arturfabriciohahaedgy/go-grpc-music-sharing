package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"net"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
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

func (s *DownloadService) DownloadWithQueue(
	reqs *pb.MultipleDownloadRequest,
	stream grpc.ServerStreamingServer[pb.MultipleFileChunk],
) error {
	// maxConcurrent := reqs.GetMaxConcurrent()

	// if reqs.GetMaxConcurrent() > 8 || reqs.GetMaxConcurrent() <= 1 {
	// 	return status.Error(codes.Internal, "número de downloads concorrentes não permitdo")
	// }

	// if maxConcurrent >= len(reqs.GetFilenames()) {
	// 	maxConcurrent = len(reqs.GetFilenames())
	// }

	// jobs := make(chan string, len(reqs.GetFilenames()))

	// for _, filename := range jobs {

	// }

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
