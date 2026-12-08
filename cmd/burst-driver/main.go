package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type TurnResponse struct {
	ActorID     string `json:"actor_id"`
	BootID      string `json:"boot_id"`
	PID         int    `json:"pid"`
	MemTurns    int    `json:"mem_turns"`
	DiskEntries int    `json:"disk_entries"`
	RootfsTurns int    `json:"rootfs_turns"`
	WorkMS      int    `json:"work_ms"`
}

type proxyEntry struct {
	actor    string
	port     int
	cmd      *exec.Cmd
	lastUsed time.Time
	inUse    int
}

type ProxyPool struct {
	mu       sync.Mutex
	atespace string
	maxOpen  int
	entries  map[string]*proxyEntry
}

func NewProxyPool(atespace string, maxOpen int) *ProxyPool {
	return &ProxyPool{
		atespace: atespace,
		maxOpen:  maxOpen,
		entries:  make(map[string]*proxyEntry),
	}
}

func (p *ProxyPool) Acquire(ctx context.Context, actor string) (int, func(), error) {
	p.mu.Lock()
	if e, ok := p.entries[actor]; ok {
		e.inUse++
		e.lastUsed = time.Now()
		port := e.port
		p.mu.Unlock()
		return port, func() { p.release(actor) }, nil
	}

	// Evict least-recently-used idle proxy if at capacity.
	if len(p.entries) >= p.maxOpen {
		p.evictIdleLocked()
	}

	port, err := pickFreePort()
	if err != nil {
		p.mu.Unlock()
		return 0, nil, err
	}

	cmd := exec.Command("kubectl", "ate", "proxy", "actor", actor, fmt.Sprintf("%d:80", port), "-a", p.atespace)
	cmd.Stdout = io.Discard
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		p.mu.Unlock()
		return 0, nil, fmt.Errorf("start proxy for %s: %w", actor, err)
	}

	entry := &proxyEntry{
		actor:    actor,
		port:     port,
		cmd:      cmd,
		lastUsed: time.Now(),
		inUse:    1,
	}
	p.entries[actor] = entry
	p.mu.Unlock()

	if err := waitForPort(ctx, port, 5*time.Second); err != nil {
		p.release(actor)
		p.killActor(actor)
		return 0, nil, fmt.Errorf("proxy for %s did not listen on :%d: %w", actor, port, err)
	}

	return port, func() { p.release(actor) }, nil
}

func (p *ProxyPool) release(actor string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.entries[actor]; ok && e.inUse > 0 {
		e.inUse--
		e.lastUsed = time.Now()
	}
}

func (p *ProxyPool) killActor(actor string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if e, ok := p.entries[actor]; ok {
		if e.cmd != nil && e.cmd.Process != nil {
			_ = e.cmd.Process.Kill()
			_, _ = e.cmd.Process.Wait()
		}
		delete(p.entries, actor)
	}
}

func (p *ProxyPool) evictIdleLocked() {
	var idle []*proxyEntry
	for _, e := range p.entries {
		if e.inUse == 0 {
			idle = append(idle, e)
		}
	}
	if len(idle) == 0 {
		return
	}
	sort.Slice(idle, func(i, j int) bool { return idle[i].lastUsed.Before(idle[j].lastUsed) })
	victim := idle[0]
	if victim.cmd != nil && victim.cmd.Process != nil {
		_ = victim.cmd.Process.Kill()
		_, _ = victim.cmd.Process.Wait()
	}
	delete(p.entries, victim.actor)
}

func (p *ProxyPool) CloseAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for name, e := range p.entries {
		if e.cmd != nil && e.cmd.Process != nil {
			_ = e.cmd.Process.Kill()
			_, _ = e.cmd.Process.Wait()
		}
		delete(p.entries, name)
	}
}

func pickFreePort() (int, error) {
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port, nil
}

func waitForPort(ctx context.Context, port int, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	addr := fmt.Sprintf("127.0.0.1:%d", port)
	for time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		conn, err := net.DialTimeout("tcp", addr, 100*time.Millisecond)
		if err == nil {
			_ = conn.Close()
			return nil
		}
		time.Sleep(50 * time.Millisecond)
	}
	return fmt.Errorf("timeout waiting for %s", addr)
}

func main() {
	atespace := flag.String("atespace", "density-demo", "Target Substrate atespace")
	actors := flag.Int("actors", 250, "Total registered actors (agent-001..agent-NNN)")
	concurrency := flag.Int("concurrency", 6, "Concurrent async turn loops (set >8 to trigger Request Parking)")
	workMS := flag.Int("work-ms", 1200, "Simulated LLM/tool work latency inside each actor (ms)")
	idleSuspend := flag.Duration("idle-suspend-after", 2*time.Second, "Hold time after a turn before suspending actor")
	proxyPoolSize := flag.Int("proxy-pool", 32, "Max cached kubectl ate proxy tunnels")
	spotlight := flag.String("spotlight-actor", "agent-042", "Actor biased for frequent Pinball migrations")
	duration := flag.Duration("duration", 0, "Total run duration (0 = run until Ctrl+C)")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if *duration > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *duration)
		defer cancel()
	}

	pool := NewProxyPool(*atespace, *proxyPoolSize)
	defer pool.CloseAll()

	// Prevent two goroutines from driving the exact same actor simultaneously.
	var activeMu sync.Mutex
	activeActors := make(map[string]bool)
	tryLockActor := func(name string) bool {
		activeMu.Lock()
		defer activeMu.Unlock()
		if activeActors[name] {
			return false
		}
		activeActors[name] = true
		return true
	}
	unlockActor := func(name string) {
		activeMu.Lock()
		delete(activeActors, name)
		activeMu.Unlock()
	}

	httpClient := &http.Client{Timeout: 20 * time.Second}
	var okCount, errCount, parkedCount atomic.Int64

	log.Printf("starting burst-driver: atespace=%s actors=%d concurrency=%d work=%dms idle_suspend=%s spotlight=%s",
		*atespace, *actors, *concurrency, *workMS, *idleSuspend, *spotlight)

	var wg sync.WaitGroup
	for workerID := 1; workerID <= *concurrency; workerID++ {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(slot)*7919))

			for {
				select {
				case <-ctx.Done():
					return
				default:
				}

				actor := pickActor(rng, *actors, *spotlight)
				if !tryLockActor(actor) {
					time.Sleep(150 * time.Millisecond)
					continue
				}

				runTurn(ctx, httpClient, pool, *atespace, actor, *workMS, *idleSuspend, &okCount, &errCount, &parkedCount)
				unlockActor(actor)

				// Stagger next arrival slightly for organic burst waves.
				jitter := time.Duration(200+rng.Intn(600)) * time.Millisecond
				select {
				case <-ctx.Done():
					return
				case <-time.After(jitter):
				}
			}
		}(workerID)
	}

	<-ctx.Done()
	log.Printf("shutting down burst-driver (ok=%d errors=%d slow_or_parked=%d)...",
		okCount.Load(), errCount.Load(), parkedCount.Load())
	wg.Wait()
}

func pickActor(rng *rand.Rand, total int, spotlight string) string {
	if spotlight != "" && rng.Float64() < 0.16 {
		return spotlight
	}
	return fmt.Sprintf("agent-%03d", 1+rng.Intn(total))
}

func runTurn(
	ctx context.Context,
	client *http.Client,
	pool *ProxyPool,
	atespace, actor string,
	workMS int,
	idleSuspend time.Duration,
	okCount, errCount, parkedCount *atomic.Int64,
) {
	port, release, err := pool.Acquire(ctx, actor)
	if err != nil {
		if ctx.Err() == nil {
			errCount.Add(1)
			log.Printf("[ERR] %-9s proxy error: %v", actor, err)
		}
		return
	}
	defer release()

	url := fmt.Sprintf("http://127.0.0.1:%d/turn?work_ms=%d", port, workMS)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, nil)
	if err != nil {
		errCount.Add(1)
		return
	}
	req.Header.Set("X-Demo-Actor", actor)

	start := time.Now()
	resp, err := client.Do(req)
	elapsed := time.Since(start)
	if err != nil {
		if ctx.Err() == nil {
			errCount.Add(1)
			log.Printf("[ERR] %-9s request failed (%s): %v", actor, elapsed.Round(time.Millisecond), err)
		}
		return
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errCount.Add(1)
		log.Printf("[HTTP %d] %-9s (%s): %s", resp.StatusCode, actor, elapsed.Round(time.Millisecond), strings.TrimSpace(string(body)))
		return
	}

	var tr TurnResponse
	_ = json.Unmarshal(body, &tr)
	okCount.Add(1)

	resumeOverhead := elapsed - time.Duration(workMS)*time.Millisecond
	tag := "OK"
	if resumeOverhead > 1200*time.Millisecond {
		parkedCount.Add(1)
		tag = "PARKED"
	}

	log.Printf("[%-6s] %-9s total=%-6s resume+net=%-6s mem_turns=%-3d disk=%-3d rootfs=%-3d boot=%s",
		tag, actor, elapsed.Round(time.Millisecond), resumeOverhead.Round(time.Millisecond),
		tr.MemTurns, tr.DiskEntries, tr.RootfsTurns, tr.BootID)

	// Hold briefly so the actor is visible on the live Worker Matrix, then suspend.
	select {
	case <-ctx.Done():
		return
	case <-time.After(idleSuspend):
	}

	suspendCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	out, err := exec.CommandContext(suspendCtx, "kubectl", "ate", "suspend", "actor", actor, "-a", atespace).CombinedOutput()
	if err != nil {
		log.Printf("[WARN] %-9s suspend failed: %v (%s)", actor, err, strings.TrimSpace(string(out)))
	}
}