package main

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"sync"
)

type Server struct {
	config      *Config
	mux         *http.ServeMux
	tempDir     string
	stateDir    string
	fileDir     string
	chunkStates map[string]map[int]bool
	mu          sync.Mutex
}

type DeleteRequest struct {
	Path string `json:"path"`
}

type ChunkState struct {
	FileHash string `json:"file_hash"`
	Chunks   []int  `json:"chunks"`
}

func NewServer(config *Config) *Server {
	tempDir := filepath.Join(config.Dir, ".chunks")
	stateDir := filepath.Join(config.Dir, ".sync_state")
	fileDir := config.Dir

	return &Server{
		config:      config,
		mux:         http.NewServeMux(),
		tempDir:     tempDir,
		stateDir:    stateDir,
		fileDir:     fileDir,
		chunkStates: make(map[string]map[int]bool),
	}
}

func (s *Server) Run() error {
	if err := os.MkdirAll(s.tempDir, 0755); err != nil {
		return fmt.Errorf("create temp dir: %w", err)
	}
	if err := os.MkdirAll(s.stateDir, 0755); err != nil {
		return fmt.Errorf("create state dir: %w", err)
	}
	if err := os.MkdirAll(s.fileDir, 0755); err != nil {
		return fmt.Errorf("create file dir: %w", err)
	}

	if err := s.loadChunkStates(); err != nil {
		log.Printf("Warning: failed to load chunk states: %v", err)
	}

	s.setupRoutes()

	addr := fmt.Sprintf(":%d", s.config.Port)
	log.Printf("Server starting on %s, storage: %s", addr, s.fileDir)
	return http.ListenAndServe(addr, s.mux)
}

func (s *Server) loadChunkStates() error {
	files, err := filepath.Glob(filepath.Join(s.stateDir, "*.json"))
	if err != nil {
		return err
	}

	for _, file := range files {
		data, err := os.ReadFile(file)
		if err != nil {
			continue
		}

		var state ChunkState
		if err := json.Unmarshal(data, &state); err != nil {
			continue
		}

		s.mu.Lock()
		if _, exists := s.chunkStates[state.FileHash]; !exists {
			s.chunkStates[state.FileHash] = make(map[int]bool)
		}
		for _, idx := range state.Chunks {
			s.chunkStates[state.FileHash][idx] = true
		}
		s.mu.Unlock()

		log.Printf("Loaded state for %s: %d chunks", state.FileHash, len(state.Chunks))
	}

	return nil
}

func (s *Server) saveChunkState(fileHash string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	state, exists := s.chunkStates[fileHash]
	if !exists {
		return nil
	}

	var chunks []int
	for idx, uploaded := range state {
		if uploaded {
			chunks = append(chunks, idx)
		}
	}

	chunkState := ChunkState{
		FileHash: fileHash,
		Chunks:   chunks,
	}

	data, err := json.MarshalIndent(chunkState, "", "  ")
	if err != nil {
		return err
	}

	stateFile := filepath.Join(s.stateDir, fileHash+".json")
	return os.WriteFile(stateFile, data, 0644)
}

func (s *Server) setupRoutes() {
	s.mux.HandleFunc("/files", s.handleFiles)
	s.mux.HandleFunc("/api/list", s.handleList)
	s.mux.HandleFunc("/api/delete", s.handleDelete)
	s.mux.HandleFunc("/api/chunk-status", s.handleChunkStatus)
}

func (s *Server) handleFiles(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodPost:
		s.handleUpload(w, r)
	case http.MethodGet:
		s.handleListFiles(w, r)
	default:
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
	}
}

func (s *Server) handleUpload(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseMultipartForm(10 * 1024 * 1024); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	path := r.FormValue("path")
	chunkIndexStr := r.FormValue("chunk_index")
	fileHash := r.FormValue("file_hash")
	fileSizeStr := r.FormValue("file_size")

	if path == "" || chunkIndexStr == "" || fileHash == "" || fileSizeStr == "" {
		http.Error(w, "Missing required fields", http.StatusBadRequest)
		return
	}

	chunkIndex, err := strconv.Atoi(chunkIndexStr)
	if err != nil {
		http.Error(w, "Invalid chunk index", http.StatusBadRequest)
		return
	}

	fileSize, err := strconv.ParseInt(fileSizeStr, 10, 64)
	if err != nil {
		http.Error(w, "Invalid file size", http.StatusBadRequest)
		return
	}

	file, _, err := r.FormFile("chunk")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	defer file.Close()

	chunkData, err := io.ReadAll(file)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	totalChunks := int((fileSize + chunkSize - 1) / chunkSize)
	isLastChunk := chunkIndex == totalChunks-1

	if !isLastChunk && len(chunkData) != chunkSize {
		http.Error(w, fmt.Sprintf("Invalid chunk size: expected %d, got %d", chunkSize, len(chunkData)), http.StatusBadRequest)
		return
	}

	if isLastChunk && len(chunkData) > chunkSize {
		http.Error(w, fmt.Sprintf("Last chunk too large: expected <= %d, got %d", chunkSize, len(chunkData)), http.StatusBadRequest)
		return
	}

	if err := s.saveChunk(path, fileHash, chunkIndex, chunkData); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	if err := s.saveChunkState(fileHash); err != nil {
		log.Printf("Warning: failed to save chunk state: %v", err)
	}

	if s.isComplete(fileHash, totalChunks) {
		if err := s.mergeChunks(path, fileHash, totalChunks); err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

func (s *Server) saveChunk(path, fileHash string, chunkIndex int, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if _, exists := s.chunkStates[fileHash]; !exists {
		s.chunkStates[fileHash] = make(map[int]bool)
	}
	s.chunkStates[fileHash][chunkIndex] = true

	chunkDir := filepath.Join(s.tempDir, fileHash)
	if err := os.MkdirAll(chunkDir, 0755); err != nil {
		return err
	}

	chunkPath := filepath.Join(chunkDir, fmt.Sprintf("chunk_%d", chunkIndex))
	return os.WriteFile(chunkPath, data, 0644)
}

func (s *Server) isComplete(fileHash string, totalChunks int) bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	state, exists := s.chunkStates[fileHash]
	if !exists {
		return false
	}

	for i := 0; i < totalChunks; i++ {
		if !state[i] {
			return false
		}
	}
	return true
}

func (s *Server) mergeChunks(path, fileHash string, totalChunks int) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	finalPath := filepath.Join(s.fileDir, path)
	if err := os.MkdirAll(filepath.Dir(finalPath), 0755); err != nil {
		return err
	}

	out, err := os.Create(finalPath)
	if err != nil {
		return err
	}
	defer out.Close()

	chunkDir := filepath.Join(s.tempDir, fileHash)
	for i := 0; i < totalChunks; i++ {
		chunkPath := filepath.Join(chunkDir, fmt.Sprintf("chunk_%d", i))
		data, err := os.ReadFile(chunkPath)
		if err != nil {
			return err
		}
		if _, err := out.Write(data); err != nil {
			return err
		}
	}

	os.RemoveAll(chunkDir)
	stateFile := filepath.Join(s.stateDir, fileHash+".json")
	os.Remove(stateFile)
	delete(s.chunkStates, fileHash)

	log.Printf("File merged: %s", path)
	return nil
}

func (s *Server) handleList(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var files []*FileInfo
	err := filepath.Walk(s.fileDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}

		relPath, err := filepath.Rel(s.fileDir, path)
		if err != nil {
			return err
		}

		hash, err := computeSHA256(path)
		if err != nil {
			return err
		}

		files = append(files, &FileInfo{
			Path:    relPath,
			SHA256:  hash,
			ModTime: info.ModTime(),
			Size:    info.Size(),
		})

		return nil
	})

	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(files)
}

func (s *Server) handleListFiles(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var files []string
	err := filepath.Walk(s.fileDir, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}

		relPath, err := filepath.Rel(s.fileDir, path)
		if err != nil {
			return err
		}

		files = append(files, relPath)
		return nil
	})

	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(files)
}

func (s *Server) handleChunkStatus(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	fileHash := r.URL.Query().Get("hash")
	if fileHash == "" {
		http.Error(w, "Missing hash parameter", http.StatusBadRequest)
		return
	}

	s.mu.Lock()
	state, exists := s.chunkStates[fileHash]
	s.mu.Unlock()

	var chunks []int
	if exists {
		for idx, uploaded := range state {
			if uploaded {
				chunks = append(chunks, idx)
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"hash":   fileHash,
		"chunks": chunks,
	})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return
	}

	var req DeleteRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	filePath := filepath.Join(s.fileDir, req.Path)
	if err := os.Remove(filePath); err != nil {
		if !os.IsNotExist(err) {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
	}

	log.Printf("File deleted: %s", req.Path)
	w.WriteHeader(http.StatusOK)
	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}
