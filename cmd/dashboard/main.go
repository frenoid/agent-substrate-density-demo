package main

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net/http"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
)

//go:embed static/*
var staticFiles embed.FS

type ActorInfo struct {
	Name       string   `json:"name"`
	State      string   `json:"state"`
	WorkerPod  string   `json:"worker_pod"`
	Version    string   `json:"version"`
	Migrations int      `json:"migrations"`
	Trail      []string `json:"trail"`
}

type WorkerInfo struct {
	Name   string      `json:"name"`
	Pool   string      `json:"pool"`
	State  string      `json:"state"`
	Actors string      `json:"actors"`
	CPU    string      `json:"cpu"`
	Memory string      `json:"memory"`
	Pod    string      `json:"pod"`
	Hosted []ActorInfo `json:"hosted"`
}

type MigrationEvent struct {
	Timestamp string `json:"timestamp"`
	Actor     string `json:"actor"`
	FromPod   string `json:"from_pod"`
	ToPod     string `json:"to_pod"`
	Version   string `json:"version"`
	Spotlight bool   `json:"spotlight"`
}

type ParkingStatus struct {
	Enabled   bool   `json:"enabled"`
	Active    int    `json:"active"`
	MaxParked int    `json:"max_parked"`
	MaxWait   string `json:"max_wait"`
}

type DashboardSnapshot struct {
	Timestamp       string           `json:"timestamp"`
	Atespace        string           `json:"atespace"`
	SpotlightActor  string           `json:"spotlight_actor"`
	TotalActors     int              `json:"total_actors"`
	RunningActors   int              `json:"running_actors"`
	ResumingActors  int              `json:"resuming_actors"`
	SuspendedActors int              `json:"suspended_actors"`
	TotalWorkers    int              `json:"total_workers"`
	TotalMigrations int              `json:"total_migrations"`
	DensityRatio    float64          `json:"density_ratio"`
	Parking         *ParkingStatus   `json:"parking,omitempty"`
	Workers         []WorkerInfo     `json:"workers"`
	Actors          []ActorInfo      `json:"actors"`
	Events          []MigrationEvent `json:"events"`
	PollError       string           `json:"poll_error,omitempty"`
}

type StateHub struct {
	mu              sync.RWMutex
	latest          DashboardSnapshot
	lastWorkerByAct map[string]string
	migrationsByAct map[string]int
	trailByAct      map[string][]string
	totalMigrations int
	events          []MigrationEvent
	subscribers     map[chan []byte]struct{}
}

func NewStateHub() *StateHub {
	return &StateHub{
		lastWorkerByAct: make(map[string]string),
		migrationsByAct: make(map[string]int),
		trailByAct:      make(map[string][]string),
		subscribers:     make(map[chan []byte]struct{}),
	}
}

func (h *StateHub) Update(atespace, spotlight, routerStatusURL string) {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Second)
	defer cancel()

	workers, wErr := fetchWorkers(ctx, "density-workers")
	actors, aErr := fetchActors(ctx, atespace)

	var pollErr string
	if wErr != nil {
		pollErr = wErr.Error()
	} else if aErr != nil {
		pollErr = aErr.Error()
	}

	parking := fetchParking(ctx, routerStatusURL)

	h.mu.Lock()
	defer h.mu.Unlock()

	byPod := make(map[string][]ActorInfo)
	running, resuming, suspended := 0, 0, 0

	for i := range actors {
		a := &actors[i]
		switch {
		case strings.Contains(a.State, "RUNNING"):
			running++
		case strings.Contains(a.State, "RESUMING"):
			resuming++
		default:
			suspended++
		}

		if a.WorkerPod != "" {
			prev := h.lastWorkerByAct[a.Name]
			if prev != "" && prev != a.WorkerPod {
				h.migrationsByAct[a.Name]++
				h.totalMigrations++
				ev := MigrationEvent{
					Timestamp: time.Now().Format("15:04:05"),
					Actor:     a.Name,
					FromPod:   shortPod(prev),
					ToPod:     shortPod(a.WorkerPod),
					Version:   a.Version,
					Spotlight: a.Name == spotlight,
				}
				h.events = append([]MigrationEvent{ev}, h.events...)
				if len(h.events) > 30 {
					h.events = h.events[:30]
				}
			}
			if prev != a.WorkerPod {
				h.lastWorkerByAct[a.Name] = a.WorkerPod
				trail := append(h.trailByAct[a.Name], shortPod(a.WorkerPod))
				if len(trail) > 6 {
					trail = trail[len(trail)-6:]
				}
				h.trailByAct[a.Name] = trail
			}
		}

		a.Migrations = h.migrationsByAct[a.Name]
		a.Trail = append([]string(nil), h.trailByAct[a.Name]...)
		if a.WorkerPod != "" {
			byPod[podBaseName(a.WorkerPod)] = append(byPod[podBaseName(a.WorkerPod)], *a)
		}
	}

	sort.Slice(workers, func(i, j int) bool { return workers[i].Pod < workers[j].Pod })
	for i := range workers {
		workers[i].Hosted = byPod[podBaseName(workers[i].Pod)]
	}

	sort.Slice(actors, func(i, j int) bool { return actors[i].Name < actors[j].Name })

	ratio := 0.0
	if len(workers) > 0 {
		ratio = float64(len(actors)) / float64(len(workers))
	}

	h.latest = DashboardSnapshot{
		Timestamp:       time.Now().Format("15:04:05"),
		Atespace:        atespace,
		SpotlightActor:  spotlight,
		TotalActors:     len(actors),
		RunningActors:   running,
		ResumingActors:  resuming,
		SuspendedActors: suspended,
		TotalWorkers:    len(workers),
		TotalMigrations: h.totalMigrations,
		DensityRatio:    ratio,
		Parking:         parking,
		Workers:         workers,
		Actors:          actors,
		Events:          append([]MigrationEvent(nil), h.events...),
		PollError:       pollErr,
	}

	payload, err := json.Marshal(h.latest)
	if err != nil {
		return
	}
	for ch := range h.subscribers {
		select {
		case ch <- payload:
		default:
		}
	}
}

func (h *StateHub) SnapshotJSON() []byte {
	h.mu.RLock()
	defer h.mu.RUnlock()
	b, _ := json.Marshal(h.latest)
	return b
}

func (h *StateHub) Subscribe() (chan []byte, func()) {
	ch := make(chan []byte, 4)
	h.mu.Lock()
	h.subscribers[ch] = struct{}{}
	h.mu.Unlock()
	return ch, func() {
		h.mu.Lock()
		delete(h.subscribers, ch)
		close(ch)
		h.mu.Unlock()
	}
}

func runKubectlAte(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "kubectl", append([]string{"ate"}, args...)...).Output()
	if err != nil {
		var exitErr *exec.ExitError
		if errors.As(err, &exitErr) {
			return "", fmt.Errorf("kubectl ate %s: %w (%s)", strings.Join(args, " "), err, strings.TrimSpace(string(exitErr.Stderr)))
		}
		return "", fmt.Errorf("kubectl ate %s: %w", strings.Join(args, " "), err)
	}
	return string(out), nil
}

func fetchActors(ctx context.Context, atespace string) ([]ActorInfo, error) {
	out, err := runKubectlAte(ctx, "get", "actors", "-a", atespace)
	if err != nil {
		return nil, err
	}
	rows := parseFixedTable(out)
	actors := make([]ActorInfo, 0, len(rows))
	for _, row := range rows {
		name := row["NAME"]
		if name == "" || !strings.HasPrefix(name, "agent-") {
			continue
		}
		pod := cleanNone(firstNonEmpty(row["WORKER POD"], row["ATEOM POD"], row["POD"]))
		actors = append(actors, ActorInfo{
			Name:      name,
			State:     strings.TrimPrefix(row["STATE"], "ACTOR_STATE_"),
			WorkerPod: pod,
			Version:   row["VERSION"],
		})
	}
	return actors, nil
}

func fetchWorkers(ctx context.Context, poolFilter string) ([]WorkerInfo, error) {
	out, err := runKubectlAte(ctx, "get", "workers")
	if err != nil {
		return nil, err
	}
	rows := parseFixedTable(out)
	var workers []WorkerInfo
	for _, row := range rows {
		if poolFilter != "" &&
			!strings.Contains(row["POOL"], poolFilter) &&
			!strings.Contains(row["POD"], poolFilter) &&
			!strings.Contains(row["NAME"], poolFilter) {
			continue
		}
		workers = append(workers, WorkerInfo{
			Name:   row["NAME"],
			Pool:   row["POOL"],
			State:  strings.TrimPrefix(row["STATE"], "WORKER_STATE_"),
			Actors: row["ACTORS"],
			CPU:    firstNonEmpty(row["CPU(MILLICORES)"], row["CPU"]),
			Memory: firstNonEmpty(row["MEMORY"], row["MEM"]),
			Pod:    cleanNone(firstNonEmpty(row["POD"], row["WORKER POD"], row["NAME"])),
		})
	}
	return workers, nil
}

var colSepRe = regexp.MustCompile(`\t+|\s{2,}`)

var statuszClient = &http.Client{
	Timeout: 2 * time.Second,
}

func fetchParking(ctx context.Context, statusURL string) *ParkingStatus {
	if statusURL == "" {
		return nil
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, statusURL, nil)
	if err != nil {
		return nil
	}
	resp, err := statuszClient.Do(req)
	if err != nil {
		return nil
	}
	body, readErr := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if readErr != nil || resp.StatusCode != http.StatusOK {
		return nil
	}

	var payload struct {
		Parking *ParkingStatus `json:"parking"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil
	}
	return payload.Parking
}

func parseFixedTable(raw string) []map[string]string {
	lines := strings.Split(strings.TrimRight(raw, "\r\n"), "\n")
	headerIdx := -1
	for i, line := range lines {
		if strings.Contains(line, "NAME") && strings.Contains(line, "STATE") {
			headerIdx = i
			break
		}
	}
	if headerIdx == -1 || headerIdx+1 >= len(lines) {
		return nil
	}

	headerLine := lines[headerIdx]
	seps := colSepRe.FindAllStringIndex(headerLine, -1)

	type colSpan struct {
		name  string
		start int
		end   int
	}
	var cols []colSpan
	pos := 0
	for _, sep := range seps {
		if sep[0] > pos {
			cols = append(cols, colSpan{name: strings.TrimSpace(headerLine[pos:sep[0]]), start: pos})
		}
		pos = sep[1]
	}
	if pos < len(headerLine) {
		cols = append(cols, colSpan{name: strings.TrimSpace(headerLine[pos:]), start: pos})
	}
	for i := range cols {
		if i+1 < len(cols) {
			cols[i].end = cols[i+1].start
		} else {
			cols[i].end = -1
		}
	}

	var result []map[string]string
	for _, line := range lines[headerIdx+1:] {
		if strings.TrimSpace(line) == "" {
			continue
		}
		row := make(map[string]string, len(cols))
		for _, c := range cols {
			if c.start >= len(line) {
				row[c.name] = ""
				continue
			}
			end := c.end
			if end == -1 || end > len(line) {
				end = len(line)
			}
			row[c.name] = strings.TrimSpace(line[c.start:end])
		}
		result = append(result, row)
	}
	return result
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}

func podBaseName(pod string) string {
	parts := strings.Split(pod, "/")
	return parts[len(parts)-1]
}

func cleanNone(v string) string {
	v = strings.TrimSpace(v)
	if v == "-" || v == "<none>" || v == "none" {
		return ""
	}
	return v
}

func shortPod(pod string) string {
	parts := strings.Split(pod, "/")
	name := parts[len(parts)-1]
	seg := strings.Split(name, "-")
	if len(seg) >= 2 {
		return "worker-" + seg[len(seg)-1]
	}
	return name
}

func main() {
	atespace := flag.String("atespace", "density-demo", "Atespace to monitor")
	spotlight := flag.String("spotlight-actor", "agent-042", "Highlighted actor for Pinball visualization")
	host := flag.String("host", "0.0.0.0", "Dashboard bind address")
	port := flag.Int("port", 8090, "Dashboard HTTP port")
	pollInterval := flag.Duration("poll", 500*time.Millisecond, "Control-plane polling interval")
	routerStatusURL := flag.String("router-statusz", "http://127.0.0.1:4040/statusz?format=json", "Optional atenet-router statusz endpoint")
	flag.Parse()

	hub := NewStateHub()
	hub.Update(*atespace, *spotlight, *routerStatusURL)

	go func() {
		ticker := time.NewTicker(*pollInterval)
		defer ticker.Stop()
		for range ticker.C {
			hub.Update(*atespace, *spotlight, *routerStatusURL)
		}
	}()

	staticSub, err := fs.Sub(staticFiles, "static")
	if err != nil {
		log.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.FS(staticSub)))
	mux.HandleFunc("/api/state", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(hub.SnapshotJSON())
	})
	mux.HandleFunc("/events", func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		ch, unsub := hub.Subscribe()
		defer unsub()

		_, _ = fmt.Fprintf(w, "data: %s\n\n", hub.SnapshotJSON())
		flusher.Flush()

		for {
			select {
			case <-r.Context().Done():
				return
			case msg := <-ch:
				_, _ = fmt.Fprintf(w, "data: %s\n\n", msg)
				flusher.Flush()
			}
		}
	})

	addr := fmt.Sprintf("%s:%d", *host, *port)
	log.Printf("dashboard live at http://%s (atespace=%s spotlight=%s)", addr, *atespace, *spotlight)
	log.Fatal(http.ListenAndServe(addr, mux))
}