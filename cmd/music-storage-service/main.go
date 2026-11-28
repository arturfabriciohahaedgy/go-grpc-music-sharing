package main

import (
	"errors"
	"io"
	"log"
	"net"
	"os"
	"path/filepath"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type MusicStorage struct {
	pb.UnimplementedMusicStorageServer
}

const ChunkSize = 64 * 1024

func (s *MusicStorage) ListMusic(_ *pb.CatalogueRequest, stream grpc.ServerStreamingServer[pb.MusicFile]) error {
	files, err := os.ReadDir("./musics")
	if err != nil {
		return status.Error(
			codes.Internal,
			"could not read music directory",
		)
	}

	for _, file := range files {
		// 	if entry.IsDir() {
		// 		continue
		// 	}
		music := &pb.MusicFile{
			Filename: file.Name(),
		}

		if err := stream.Send(music); err != nil {
			return err
		}
	}

	return nil
}

func (s *MusicStorage) GetMusic(req *pb.MusicRequest, stream grpc.ServerStreamingServer[pb.FileChunk]) error {

	filename := req.GetFilename()

	path := filepath.Join("musics", filename)

	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return status.Error(codes.NotFound, "file not found")
	}
	if err != nil {
		return status.Error(codes.Internal, "could not open file")
	}
	defer file.Close()

	buffer := make([]byte, ChunkSize)
	for {
		numberOfBytes, err := file.Read(buffer)

		if numberOfBytes > 0 {
			chunk := &pb.FileChunk{
				Data: buffer[:numberOfBytes],
			}

			if sendErr := stream.Send(chunk); sendErr != nil {
				return sendErr
			}
		}

		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return status.Error(codes.Internal, "file read failed")
		}
	}

	return nil
}

func main() {
	listener, err := net.Listen("tcp", ":50051")
	if err != nil {
		log.Fatal(err)
	}

	server := grpc.NewServer()

	pb.RegisterMusicStorageServer(server, &MusicStorage{})

	log.Println("Server listening on port 50051")

	if err := server.Serve(listener); err != nil {
		log.Fatal(err)
	}
}
