package main

import (
	"flag"
	"fmt"
	"log"
	"os"
	"time"
)

const (
	chunkSize = 4 * 1024 * 1024 // 4MB
)

type Config struct {
	SrcDir  string
	DstURL  string
	Jobs    int
	Delete  bool
	Port    int
	Dir     string
}

type FileInfo struct {
	Path    string    `json:"path"`
	SHA256  string    `json:"sha256"`
	ModTime time.Time `json:"mod_time"`
	Size    int64     `json:"size"`
}

type Stats struct {
	FilesSynced   int
	FilesSkipped  int
	FilesDeleted  int
	BytesUploaded int64
	StartTime     time.Time
}

func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	switch os.Args[1] {
	case "sync":
		runSync()
	case "server":
		runServer()
	default:
		fmt.Printf("Unknown command: %s\n", os.Args[1])
		printUsage()
		os.Exit(1)
	}
}

func printUsage() {
	fmt.Println("Usage:")
	fmt.Println("  sync --src <local-dir> --dst <server-url> [--jobs N] [--delete]")
	fmt.Println("  server --dir <storage-dir> --port <port>")
}

func runSync() {
	syncCmd := flag.NewFlagSet("sync", flag.ExitOnError)
	src := syncCmd.String("src", "", "Source directory")
	dst := syncCmd.String("dst", "", "Destination server URL (e.g., http://server:8080/files)")
	jobs := syncCmd.Int("jobs", 5, "Number of concurrent uploads")
	deleteFlag := syncCmd.Bool("delete", false, "Delete extraneous files from destination")
	
	syncCmd.Parse(os.Args[2:])

	if *src == "" || *dst == "" {
		fmt.Println("Error: --src and --dst are required")
		syncCmd.PrintDefaults()
		os.Exit(1)
	}

	config := &Config{
		SrcDir: *src,
		DstURL: *dst,
		Jobs:   *jobs,
		Delete: *deleteFlag,
	}

	syncer := NewSyncer(config)
	if err := syncer.Run(); err != nil {
		log.Fatalf("Sync failed: %v", err)
	}
}

func runServer() {
	serverCmd := flag.NewFlagSet("server", flag.ExitOnError)
	dir := serverCmd.String("dir", "./files", "Storage directory for uploaded files")
	port := serverCmd.Int("port", 8080, "Server port")
	
	serverCmd.Parse(os.Args[2:])

	config := &Config{
		Dir:  *dir,
		Port: *port,
	}

	server := NewServer(config)
	if err := server.Run(); err != nil {
		log.Fatalf("Server failed: %v", err)
	}
}
