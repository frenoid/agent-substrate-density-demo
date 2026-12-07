package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	durableHistoryPath = "/data/history.jsonl"
	rootfsCounterPath  = "/tmp/rootfs-turns.txt"
)

type TurnRecord struct {
	Turn      int    `json:"turn"`
	Timestamp string `json:"timestamp"`
	Note      string `json:"note"`
}

type TurnResponse struct {
	ActorID      string       `json:"actor_id"`
	BootID       string       `json:"boot_id"`
	PID          int          `json:"pid"`
	MemTurns     int          `json:"mem_turns"`
	DiskEntries  int          `json:"disk_entries"`
	RootfsTurns  int          `json:"rootfs_turns"`
	WorkMS       int          `json:"work_ms"`
	RecentTurns  []TurnRecord `json:"recent_turns"`
}

type AgentState struct {
	mu       sync.Mutex
	bootID   string
	memTurns int
}

func main() {
	port := os.Getenv("PORT")
	if port == "" {
		port = "80"
	}

	state := &AgentState{
		bootID: fmt.Sprintf("boot-%d", time.Now().UnixNano()%1_000_000),
	}

	if err := os.MkdirAll(filepath.Dir(durableHistoryPath), 0o755); err != nil {
		log.Fatalf("failed to create /data directory: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("/turn", state.handleTurn)
	mux.HandleFunc("/", state.handleTurn)

	srv := &http.Server{
		Addr:              ":" + port,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	log.Printf("stateful-agent listening on :%s (boot_id=%s pid=%d)", port, state.bootID, os.Getpid())
	if err := srv.ListenAndServe(); err != nil {
		log.Fatalf("server exited: %v", err)
	}
}

func (s *AgentState) handleTurn(w http.ResponseWriter, r *http.Request) {
	workMS := 1200
	if raw := r.URL.Query().Get("work_ms"); raw != "" {
		if parsed, err := strconv.Atoi(raw); err == nil && parsed >= 0 && parsed <= 15000 {
			workMS = parsed
		}
	}

	// Simulate LLM token streaming / external tool I/O wait.
	if workMS > 0 {
		time.Sleep(time.Duration(workMS) * time.Millisecond)
	}

	actorID := r.Header.Get("X-Demo-Actor")
	if actorID == "" {
		actorID = "unknown"
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Memory layer (survives only under SNAPSHOT_FIDELITY_MEMORY)
	s.memTurns++

	// 2. DurableDir volume layer (/data/history.jsonl)
	rec := TurnRecord{
		Turn:      s.memTurns,
		Timestamp: time.Now().UTC().Format(time.RFC3339),
		Note:      fmt.Sprintf("completed turn %d (work=%dms)", s.memTurns, workMS),
	}
	diskEntries, recent, err := appendDurableRecord(rec)
	if err != nil {
		http.Error(w, fmt.Sprintf("durable write failed: %v", err), http.StatusInternalServerError)
		return
	}

	// 3. Container writable rootfs layer (/tmp/rootfs-turns.txt)
	rootfsTurns, err := incrementRootfsCounter()
	if err != nil {
		http.Error(w, fmt.Sprintf("rootfs write failed: %v", err), http.StatusInternalServerError)
		return
	}

	resp := TurnResponse{
		ActorID:     actorID,
		BootID:      s.bootID,
		PID:         os.Getpid(),
		MemTurns:    s.memTurns,
		DiskEntries: diskEntries,
		RootfsTurns: rootfsTurns,
		WorkMS:      workMS,
		RecentTurns: recent,
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(resp)
}

func appendDurableRecord(rec TurnRecord) (int, []TurnRecord, error) {
	f, err := os.OpenFile(durableHistoryPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		return 0, nil, err
	}
	line, err := json.Marshal(rec)
	if err != nil {
		_ = f.Close()
		return 0, nil, err
	}
	_, err = f.Write(append(line, '\n'))
	_ = f.Close()
	if err != nil {
		return 0, nil, err
	}

	rf, err := os.Open(durableHistoryPath)
	if err != nil {
		return 0, nil, err
	}
	defer rf.Close()

	var all []TurnRecord
	scanner := bufio.NewScanner(rf)
	for scanner.Scan() {
		var item TurnRecord
		if err := json.Unmarshal(scanner.Bytes(), &item); err == nil {
			all = append(all, item)
		}
	}
	if err := scanner.Err(); err != nil {
		return 0, nil, err
	}

	start := 0
	if len(all) > 5 {
		start = len(all) - 5
	}
	return len(all), all[start:], nil
}

func incrementRootfsCounter() (int, error) {
	count := 0
	if raw, err := os.ReadFile(rootfsCounterPath); err == nil {
		if parsed, err := strconv.Atoi(strings.TrimSpace(string(raw))); err == nil {
			count = parsed
		}
	}
	count++
	err := os.WriteFile(rootfsCounterPath, []byte(strconv.Itoa(count)+"\n"), 0o644)
	return count, err
}