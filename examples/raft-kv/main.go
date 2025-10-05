package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	nodepkg "github.com/thiagozs/go-raft/node"
	"github.com/thiagozs/go-raft/storage"
	"github.com/thiagozs/go-raft/transport"
)

type stdLogger struct {
	id      string
	inner   *log.Logger
	verbose bool
}

func (l stdLogger) Debugf(format string, args ...any) {
	if l.verbose {
		l.inner.Printf("DEBUG "+format, args...)
	}
}

func (l stdLogger) Infof(format string, args ...any) {
	l.inner.Printf("INFO "+format, args...)
}

func (l stdLogger) Errorf(format string, args ...any) {
	l.inner.Printf("ERROR "+format, args...)
}

type kvRequest struct {
	Key   string `json:"key"`
	Value string `json:"value"`
}

type peerRequest struct {
	ID   string `json:"id"`
	Addr string `json:"addr"`
}

func main() {
	var (
		id          = flag.String("id", "", "unique node identifier")
		httpAddr    = flag.String("http", ":8080", "HTTP listen address for Raft RPCs and the KV API")
		peerFlag    = flag.String("peers", "", "comma-separated peer definitions (id=addr or id:addr)")
		backendType = flag.String("backend", "memory", "storage backend: memory|bolt|badger")
		dataDir     = flag.String("data", "", "data directory for persistent backends")
		verboseLog  = flag.Bool("verbose", false, "enable debug logging")
	)
	flag.Parse()

	if *id == "" {
		log.Fatal("--id must be provided")
	}

	peerMap := parsePeers(*peerFlag)

	backend, err := buildBackend(*backendType, *dataDir, *id)
	if err != nil {
		log.Fatalf("storage error: %v", err)
	}
	defer backend.Close()

	httpTransport := transport.NewHTTPTransport(transport.HTTPConfig{
		ID:            *id,
		ListenAddress: *httpAddr,
	})

	for peerID, addr := range peerMap {
		httpTransport.SetPeer(peerID, addr)
	}

	logger := stdLogger{
		id:      *id,
		inner:   log.New(os.Stdout, fmt.Sprintf("[%s] ", *id), log.LstdFlags|log.Lmicroseconds),
		verbose: *verboseLog,
	}

	n, err := nodepkg.NewNode(
		nodepkg.WithID(*id),
		nodepkg.WithPeers(peerMap),
		nodepkg.WithBackend(backend),
		nodepkg.WithTransport(httpTransport),
		nodepkg.WithLogger(logger),
	)
	if err != nil {
		log.Fatalf("failed to create node: %v", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	peerMu := &sync.RWMutex{}

	registerHTTPHandlers(httpTransport, n, peerMu, peerMap)

	if err := n.Start(ctx); err != nil {
		log.Fatalf("failed to start node: %v", err)
	}

	logger.Infof("raft node %s listening on %s", *id, *httpAddr)

	<-ctx.Done()

	logger.Infof("shutting down")
	n.Stop()
}

func registerHTTPHandlers(t *transport.HTTPTransport, n *nodepkg.Node, peerMu *sync.RWMutex, peers map[string]string) {
	mux := t.Mux()

	mux.Handle("/metrics", promhttp.Handler())

	mux.HandleFunc("/kv/", func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.URL.Path, "/kv/")
		if key == "" {
			http.Error(w, "missing key", http.StatusBadRequest)
			return
		}

		switch r.Method {
		case http.MethodPut, http.MethodPost:
			var req kvRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "invalid payload", http.StatusBadRequest)
				return
			}
			if len(req.Value) == 0 {
				http.Error(w, "value must be provided", http.StatusBadRequest)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			if err := n.Set(ctx, key, []byte(req.Value)); err != nil {
				handleNodeError(w, peerMu, peers, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		case http.MethodGet:
			ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
			defer cancel()
			value, err := n.Get(ctx, key)
			if err != nil {
				handleNodeError(w, peerMu, peers, err)
				return
			}
			writeJSON(w, map[string]any{"key": key, "value": string(value)})
		case http.MethodDelete:
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			if err := n.Delete(ctx, key); err != nil {
				handleNodeError(w, peerMu, peers, err)
				return
			}
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/peers", func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case http.MethodPost:
			var req peerRequest
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
				http.Error(w, "invalid payload", http.StatusBadRequest)
				return
			}
			if req.ID == "" || req.Addr == "" {
				http.Error(w, "id and addr are required", http.StatusBadRequest)
				return
			}
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			if err := n.AddPeer(ctx, req.ID, req.Addr); err != nil {
				handleNodeError(w, peerMu, peers, err)
				return
			}
			peerMu.Lock()
			peers[req.ID] = req.Addr
			peerMu.Unlock()
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/peers/", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodDelete {
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		peerID := strings.TrimPrefix(r.URL.Path, "/peers/")
		if peerID == "" {
			http.Error(w, "missing peer id", http.StatusBadRequest)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err := n.RemovePeer(ctx, peerID); err != nil {
			handleNodeError(w, peerMu, peers, err)
			return
		}
		peerMu.Lock()
		delete(peers, peerID)
		peerMu.Unlock()
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("/raft/status", func(w http.ResponseWriter, r *http.Request) {
		status := map[string]any{
			"id":            n.ID(),
			"state":         stateString(n.State()),
			"term":          n.CurrentTerm(),
			"leader":        n.LeaderID(),
			"commit_index":  n.CommitIndex(),
			"applied_index": n.AppliedIndex(),
		}
		writeJSON(w, status)
	})
}

func handleNodeError(w http.ResponseWriter, peerMu *sync.RWMutex, peers map[string]string, err error) {
	switch {
	case errors.Is(err, storage.ErrNotFound):
		http.Error(w, "not found", http.StatusNotFound)
	default:
		var notLeader nodepkg.ErrNotLeader
		if errors.As(err, &notLeader) {
			leader := notLeader.LeaderID
			if leader != "" {
				peerMu.RLock()
				addr, ok := peers[leader]
				peerMu.RUnlock()
				if ok {
					w.Header().Set("X-Leader-Addr", addr)
				}
			}
			http.Error(w, err.Error(), http.StatusConflict)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func writeJSON(w http.ResponseWriter, payload any) {
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(payload); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

func parsePeers(raw string) map[string]string {
	peers := make(map[string]string)
	if raw == "" {
		return peers
	}
	parts := strings.Split(raw, ",")
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := splitPeer(part)
		if !ok {
			log.Fatalf("invalid peer format %q", part)
		}
		peers[strings.TrimSpace(id)] = strings.TrimSpace(addr)
	}
	return peers
}

func splitPeer(expr string) (string, string, bool) {
	for _, sep := range []string{"=", "@"} {
		if idx := strings.Index(expr, sep); idx != -1 {
			return expr[:idx], expr[idx+1:], true
		}
	}
	if idx := strings.Index(expr, ":"); idx != -1 {
		return expr[:idx], expr[idx:], true
	}
	return "", "", false
}

func buildBackend(kind, dataDir, id string) (storage.Backend, error) {
	switch strings.ToLower(kind) {
	case "memory":
		return storage.NewMemoryBackend(), nil
	case "bolt":
		if dataDir == "" {
			return nil, fmt.Errorf("bolt backend requires --data directory")
		}
		path := filepath.Join(dataDir, fmt.Sprintf("%s.bolt", id))
		return storage.NewBoltBackend(path)
	case "badger":
		if dataDir == "" {
			return nil, fmt.Errorf("badger backend requires --data directory")
		}
		path := filepath.Join(dataDir, fmt.Sprintf("%s.badger", id))
		return storage.NewBadgerBackend(path)
	default:
		return nil, fmt.Errorf("unknown backend %q", kind)
	}
}

func stateString(state nodepkg.NodeState) string {
	switch state {
	case nodepkg.Leader:
		return "leader"
	case nodepkg.Candidate:
		return "candidate"
	default:
		return "follower"
	}
}
