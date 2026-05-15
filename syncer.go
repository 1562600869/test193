package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"mime/multipart"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"time"
)

type Syncer struct {
	config *Config
	stats  *Stats
	local  map[string]*FileInfo
	remote map[string]*FileInfo
}

type ChunkStatus struct {
	ChunkIndex int    `json:"chunk_index"`
	Uploaded   bool   `json:"uploaded"`
}

func NewSyncer(config *Config) *Syncer {
	return &Syncer{
		config: config,
		stats: &Stats{
			StartTime: time.Now(),
		},
		local:  make(map[string]*FileInfo),
		remote: make(map[string]*FileInfo),
	}
}

func (s *Syncer) Run() error {
	log.Println("Starting file sync...")

	if err := s.scanLocalFiles(); err != nil {
		return fmt.Errorf("scan local files failed: %w", err)
	}

	log.Printf("Found %d local files", len(s.local))

	if err := s.getRemoteFileList(); err != nil {
		return fmt.Errorf("get remote file list failed: %w", err)
	}

	log.Printf("Found %d remote files", len(s.remote))

	toSync := s.getFilesToSync()
	toDelete := s.getFilesToDelete()

	log.Printf("Files to sync: %d, files to delete: %d", len(toSync), len(toDelete))

	if err := s.syncFiles(toSync); err != nil {
		return fmt.Errorf("sync files failed: %w", err)
	}

	if len(toDelete) > 0 && s.config.Delete {
		if err := s.deleteRemoteFiles(toDelete); err != nil {
			return fmt.Errorf("delete remote files failed: %w", err)
		}
	}

	s.printStats()
	return nil
}

func (s *Syncer) scanLocalFiles() error {
	absSrc, err := filepath.Abs(s.config.SrcDir)
	if err != nil {
		return err
	}

	if _, err := os.Stat(absSrc); os.IsNotExist(err) {
		return fmt.Errorf("source directory does not exist: %s", absSrc)
	}

	err = filepath.Walk(absSrc, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}

		relPath, err := filepath.Rel(absSrc, path)
		if err != nil {
			return err
		}

		hash, err := computeSHA256(path)
		if err != nil {
			return fmt.Errorf("compute hash for %s: %w", path, err)
		}

		s.local[relPath] = &FileInfo{
			Path:    relPath,
			SHA256:  hash,
			ModTime: info.ModTime(),
			Size:    info.Size(),
		}

		return nil
	})

	return err
}

func computeSHA256(filePath string) (string, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return "", err
	}
	defer file.Close()

	hasher := sha256.New()
	if _, err := io.Copy(hasher, file); err != nil {
		return "", err
	}

	return hex.EncodeToString(hasher.Sum(nil)), nil
}

func (s *Syncer) getRemoteFileList() error {
	u, err := url.Parse(s.config.DstURL)
	if err != nil {
		return err
	}

	listURL := u.Scheme + "://" + u.Host + "/api/list"
	resp, err := http.Get(listURL)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("server returned %d: %s", resp.StatusCode, body)
	}

	var remoteFiles []*FileInfo
	if err := json.NewDecoder(resp.Body).Decode(&remoteFiles); err != nil {
		return err
	}

	for _, f := range remoteFiles {
		s.remote[f.Path] = f
	}

	return nil
}

func (s *Syncer) getFilesToSync() []*FileInfo {
	var toSync []*FileInfo

	for relPath, localFile := range s.local {
		remoteFile, exists := s.remote[relPath]
		if !exists || remoteFile.SHA256 != localFile.SHA256 {
			toSync = append(toSync, localFile)
		} else {
			s.stats.FilesSkipped++
		}
	}

	return toSync
}

func (s *Syncer) getFilesToDelete() []string {
	if !s.config.Delete {
		return nil
	}

	var toDelete []string
	for relPath := range s.remote {
		if _, exists := s.local[relPath]; !exists {
			toDelete = append(toDelete, relPath)
		}
	}
	return toDelete
}

func (s *Syncer) syncFiles(files []*FileInfo) error {
	if len(files) == 0 {
		return nil
	}

	sem := make(chan struct{}, s.config.Jobs)
	var wg sync.WaitGroup
	errChan := make(chan error, len(files))

	for _, file := range files {
		wg.Add(1)
		go func(f *FileInfo) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()

			if err := s.uploadFile(f); err != nil {
				errChan <- fmt.Errorf("upload %s: %w", f.Path, err)
			}
		}(file)
	}

	wg.Wait()
	close(errChan)

	for err := range errChan {
		if err != nil {
			return err
		}
	}

	return nil
}

func (s *Syncer) uploadFile(file *FileInfo) error {
	log.Printf("Uploading: %s", file.Path)

	localPath := filepath.Join(s.config.SrcDir, file.Path)

	chunks := (file.Size + chunkSize - 1) / chunkSize

	uploadedChunks, err := s.getUploadedChunks(file.SHA256)
	if err != nil {
		log.Printf("Warning: failed to get chunk status: %v", err)
		uploadedChunks = make(map[int]bool)
	}

	if len(uploadedChunks) > 0 {
		log.Printf("Resuming %s: %d/%d chunks already uploaded", file.Path, len(uploadedChunks), chunks)
	}

	chunksUploaded := 0
	for i := int64(0); i < chunks; i++ {
		if uploadedChunks[int(i)] {
			continue
		}
		if err := s.uploadChunk(localPath, file, i); err != nil {
			return err
		}
		chunksUploaded++
	}

	s.stats.FilesSynced++
	log.Printf("Uploaded: %s (%d new chunks)", file.Path, chunksUploaded)
	return nil
}

func (s *Syncer) getUploadedChunks(fileHash string) (map[int]bool, error) {
	u, err := url.Parse(s.config.DstURL)
	if err != nil {
		return nil, err
	}

	statusURL := u.Scheme + "://" + u.Host + "/api/chunk-status?hash=" + fileHash
	resp, err := http.Get(statusURL)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("server returned %d", resp.StatusCode)
	}

	var result struct {
		Hash   string `json:"hash"`
		Chunks []int  `json:"chunks"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}

	uploaded := make(map[int]bool)
	for _, idx := range result.Chunks {
		uploaded[idx] = true
	}

	return uploaded, nil
}

func (s *Syncer) uploadChunk(localPath string, file *FileInfo, chunkIdx int64) error {
	fileInfo, err := os.Stat(localPath)
	if err != nil {
		return err
	}

	start := chunkIdx * chunkSize
	end := start + chunkSize
	if end > fileInfo.Size() {
		end = fileInfo.Size()
	}

	f, err := os.Open(localPath)
	if err != nil {
		return err
	}
	defer f.Close()

	_, err = f.Seek(start, io.SeekStart)
	if err != nil {
		return err
	}

	chunkData := make([]byte, end-start)
	_, err = io.ReadFull(f, chunkData)
	if err != nil {
		return err
	}

	body := &bytes.Buffer{}
	writer, err := createMultipartBody(body, file.Path, chunkData, chunkIdx, file.SHA256, file.Size)
	if err != nil {
		return err
	}

	req, err := http.NewRequest("POST", s.config.DstURL, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", writer.FormDataContentType())

	client := &http.Client{Timeout: 5 * time.Minute}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		respBody, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("upload chunk %d failed: %d - %s", chunkIdx, resp.StatusCode, respBody)
	}

	s.stats.BytesUploaded += int64(len(chunkData))
	return nil
}

func createMultipartBody(body *bytes.Buffer, path string, chunkData []byte, chunkIdx int64, fileHash string, fileSize int64) (*multipart.Writer, error) {
	writer := multipart.NewWriter(body)

	if err := writer.WriteField("path", path); err != nil {
		return nil, err
	}
	if err := writer.WriteField("chunk_index", strconv.FormatInt(chunkIdx, 10)); err != nil {
		return nil, err
	}
	if err := writer.WriteField("file_hash", fileHash); err != nil {
		return nil, err
	}
	if err := writer.WriteField("file_size", strconv.FormatInt(fileSize, 10)); err != nil {
		return nil, err
	}

	part, err := writer.CreateFormFile("chunk", filepath.Base(path))
	if err != nil {
		return nil, err
	}
	_, err = part.Write(chunkData)
	if err != nil {
		return nil, err
	}

	writer.Close()
	return writer, nil
}

func (s *Syncer) deleteRemoteFiles(paths []string) error {
	u, err := url.Parse(s.config.DstURL)
	if err != nil {
		return err
	}

	deleteURL := u.Scheme + "://" + u.Host + "/api/delete"

	for _, path := range paths {
		log.Printf("Deleting remote file: %s", path)
		
		data, _ := json.Marshal(map[string]string{"path": path})
		resp, err := http.Post(deleteURL, "application/json", bytes.NewReader(data))
		if err != nil {
			return err
		}
		resp.Body.Close()

		if resp.StatusCode == http.StatusOK {
			s.stats.FilesDeleted++
			log.Printf("Deleted: %s", path)
		}
	}

	return nil
}

func (s *Syncer) printStats() {
	duration := time.Since(s.stats.StartTime)
	fmt.Println("\n=== Sync Statistics ===")
	fmt.Printf("Files synced:    %d\n", s.stats.FilesSynced)
	fmt.Printf("Files skipped:   %d\n", s.stats.FilesSkipped)
	fmt.Printf("Files deleted:   %d\n", s.stats.FilesDeleted)
	fmt.Printf("Bytes uploaded:  %d (%.2f MB)\n", s.stats.BytesUploaded, float64(s.stats.BytesUploaded)/1024/1024)
	fmt.Printf("Time taken:      %v\n", duration.Round(time.Millisecond))
	fmt.Println("======================")
}
