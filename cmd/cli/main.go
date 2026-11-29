package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	pb "github.com/arturfabriciohahaedgy/go-grpc-music-sharing/gen"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

var (
	addr = flag.String("addr", "localhost:50052", "the address to connect to")
)

func download(ctx context.Context, client pb.DownloadServiceClient, filename string, outputPath string,
) error {
	stream, err := client.DownloadMusic(ctx, &pb.DownloadRequest{Filename: filename})
	if err != nil {
		return err
	}

	tempPath := outputPath + ".part"

	file, err := os.Create(tempPath)
	if err != nil {
		return err
	}
	defer file.Close()
	defer os.Remove(tempPath)

	var totalBytes int64

	for {
		chunk, err := stream.Recv()

		if errors.Is(err, io.EOF) {
			break
		}

		if err != nil {
			return err
		}
		numberOfBytes, err := file.Write(chunk.GetData())
		if err != nil {
			return err
		}

		totalBytes += int64(numberOfBytes)
	}

	if err := file.Close(); err != nil {
		return err
	}
	if err := os.Rename(tempPath, outputPath); err != nil {
		return err
	}
	fmt.Printf("\nDownload complete: %s\n", outputPath)

	return nil
}

func downloadMultipleMusic(
	ctx context.Context,
	client pb.DownloadServiceClient,
	filenames []string,
	maxConcurrent uint32,
	isLinear bool,
) error {

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var stream grpc.ServerStreamingClient[pb.MultipleFileChunk]
	var err error

	if !isLinear {
		stream, err = client.DownloadWithQueue(
			ctx,
			&pb.MultipleDownloadRequest{
				Filenames:     filenames,
				MaxConcurrent: maxConcurrent,
			},
		)
	} else {
		stream, err = client.DownloadMultipleLinear(
			ctx,
			&pb.MultipleDownloadRequest{
				Filenames: filenames,
				// MaxConcurrent: maxConcurrent,
			},
		)

	}
	if err != nil {
		return err
	}

	files := make(map[string]*os.File)

	// Close any remaining open files if the function terminates.
	defer func() {
		for _, file := range files {
			file.Close()
		}
	}()

	for {
		response, err := stream.Recv()

		if errors.Is(err, io.EOF) {
			if len(files) != 0 {
				return errors.New("incomplete file transfers")
			}
			return nil
		}

		if err != nil {
			return err
		}

		filename := response.GetFilename()

		// Prevent writing outside the download directory.
		if filename == "" ||
			filename == "." ||
			filename == ".." ||
			filepath.Base(filename) != filename {
			return fmt.Errorf("invalid filename: %q", filename)
		}

		file, exists := files[filename]

		if !exists {
			file, err = os.Create(
				filepath.Join("downloaded_music", filename),
			)
			if err != nil {
				return err
			}

			files[filename] = file

			fmt.Printf("Started downloading: %s\n", filename)
		}

		if chunk := response.GetChunk(); chunk != nil {
			if _, err := file.Write(chunk.GetData()); err != nil {
				return err
			}
		}

		if response.GetCompleted() {
			if err := file.Close(); err != nil {
				return err
			}

			delete(files, filename)

			fmt.Printf("Finished downloading: %s\n", filename)
		}
	}
}

func main() {
	flag.Parse()

	conn, err := grpc.NewClient(*addr, grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		log.Fatalf("did not connect: %v", err)
	}
	defer conn.Close()
	client := pb.NewDownloadServiceClient(conn)

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	// r, err := c.DownloadMusic(pb.DownloadRequest{Filename: "Local Elevator.mp3"})
	err = download(ctx, client, "Local Elevator.mp3", "downloaded_music/single_download_music.mp3")
	// c.DownloadMusic(pb.DownloadRequest{Filename: "Local Elevator.mp3"})
	if err != nil {
		log.Fatalf("could not greet: %v", err)
	}

	catalogue, err := client.GetCatalogue(
		ctx,
		&pb.CatalogueRequest{},
	)
	if err != nil {
		log.Fatal(err)
	}

	for _, music := range catalogue.GetFiles() {
		fmt.Println(music.GetFilename())
	}

	err = downloadMultipleMusic(
		ctx,
		client,
		[]string{
			"Darkest Child.mp3",
			"Deck the Halls B.mp3",
			"Fluffing a Duck.mp3",
			"If I Had a Chicken.mp3",
			"Investigations.mp3",
			"Jingle Bells.mp3",
		},
		2,
		false,
	)
	if err != nil {
		log.Fatal(err)
	}
}
