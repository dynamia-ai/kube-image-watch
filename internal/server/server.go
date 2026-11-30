package server

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// SnapshotProvider supplies the latest read-only ClusterSnapshot.
type SnapshotProvider interface {
	Snapshot() model.ClusterSnapshot
}

// Server serves read-only liveness, readiness, and cluster snapshot HTTP endpoints.
type Server struct {
	listenAddr   string
	provider     SnapshotProvider
	logger       *slog.Logger
	shuttingDown atomic.Bool
	httpServer   *http.Server
}

// New constructs a read-only HTTP Server bound to listenAddr (127.0.0.1:8080 by default).
func New(listenAddr string, provider SnapshotProvider, logger *slog.Logger) *Server {
	if listenAddr == "" {
		listenAddr = "127.0.0.1:8080"
	}
	if logger == nil {
		logger = slog.Default()
	}
	s := &Server{
		listenAddr: listenAddr,
		provider:   provider,
		logger:     logger,
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealthz)
	mux.HandleFunc("/readyz", s.handleReadyz)
	mux.HandleFunc("/api/v1/snapshot", s.handleSnapshot)

	s.httpServer = &http.Server{
		Addr:              listenAddr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}
	return s
}

// Handler exposes the HTTP mux for unit tests.
func (s *Server) Handler() http.Handler {
	return s.httpServer.Handler
}

// MarkShuttingDown immediately flips /readyz to 503 prior to graceful connection drain.
func (s *Server) MarkShuttingDown() {
	s.shuttingDown.Store(true)
}

// Start binds the TCP listener and runs the HTTP server until ctx is cancelled.
func (s *Server) Start(ctx context.Context) error {
	var lc net.ListenConfig
	ln, err := lc.Listen(ctx, "tcp", s.listenAddr)
	if err != nil {
		return err
	}
	s.logger.Info("starting read-only http server", "listenAddr", ln.Addr().String())

	errCh := make(chan error, 1)
	go func() {
		if serveErr := s.httpServer.Serve(ln); serveErr != nil && !errors.Is(serveErr, http.ErrServerClosed) {
			errCh <- serveErr
			return
		}
		errCh <- nil
	}()

	select {
	case <-ctx.Done():
		s.MarkShuttingDown()
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = s.httpServer.Shutdown(shutdownCtx)
		return <-errCh
	case serveErr := <-errCh:
		return serveErr
	}
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	if s.shuttingDown.Load() {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"status":     "shutting_down",
			"syncStatus": "shutting_down",
		})
		return
	}
	snap := s.provider.Snapshot()
	if snap.SyncStatus == model.SyncStatusSynced {
		writeJSON(w, http.StatusOK, map[string]string{
			"status":     "ready",
			"syncStatus": string(snap.SyncStatus),
		})
		return
	}
	writeJSON(w, http.StatusServiceUnavailable, map[string]any{
		"status":           "not_ready",
		"syncStatus":       snap.SyncStatus,
		"apiReachable":     snap.APIReachable,
		"unhealthyStreams": len(snap.UnhealthyStreams),
	})
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if !allowReadMethod(w, r) {
		return
	}
	snap := s.provider.Snapshot()
	if snap.SyncStatus == model.SyncStatusStale {
		w.Header().Set("X-Snapshot-Stale", "true")
	}
	writeJSON(w, http.StatusOK, snap)
}

func allowReadMethod(w http.ResponseWriter, r *http.Request) bool {
	if r.Method == http.MethodGet || r.Method == http.MethodHead {
		return true
	}
	w.Header().Set("Allow", "GET, HEAD")
	http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	return false
}

func writeJSON(w http.ResponseWriter, statusCode int, body any) {
	payload, err := json.Marshal(body)
	if err != nil {
		http.Error(w, "internal serialization error", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(statusCode)
	_, _ = w.Write(append(payload, '\n'))
}
