package server_test

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/server"
)

type stubSnapshotProvider struct {
	mu   sync.Mutex
	snap model.ClusterSnapshot
}

func (p *stubSnapshotProvider) Snapshot() model.ClusterSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.snap
}

func (p *stubSnapshotProvider) Set(s model.ClusterSnapshot) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.snap = s
}

func TestServerEndpointsSyncingSyncedStaleAndShutdown(t *testing.T) {
	now := time.Date(2026, 11, 28, 16, 0, 0, 0, time.UTC)
	prov := &stubSnapshotProvider{
		snap: model.ClusterSnapshot{
			ClusterName:  "gpu-staging",
			SyncStatus:   model.SyncStatusSyncing,
			APIReachable: true,
			GeneratedAt:  now,
		},
	}
	srv := server.New("127.0.0.1:0", prov, nil)
	h := srv.Handler()

	// 1. /healthz returns 200 while /readyz returns 503 during syncing.
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/healthz", nil))
	assert.Equal(t, http.StatusOK, rec.Code)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)

	// 2. Synced -> /readyz returns 200 and /api/v1/snapshot omits X-Snapshot-Stale.
	prov.Set(model.ClusterSnapshot{
		ClusterName:  "gpu-staging",
		SyncStatus:   model.SyncStatusSynced,
		APIReachable: true,
		GeneratedAt:  now,
		Workloads:    []model.WorkloadSnapshot{},
	})
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusOK, rec.Code)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/snapshot", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, rec.Header().Get("X-Snapshot-Stale"))

	// 3. Stale -> /readyz returns 503 and /api/v1/snapshot sets X-Snapshot-Stale: true + unhealthyStreams.
	prov.Set(model.ClusterSnapshot{
		ClusterName:  "gpu-staging",
		SyncStatus:   model.SyncStatusStale,
		APIReachable: true,
		UnhealthyStreams: []model.StreamHealth{
			{Namespace: "ml-system", Resource: "pods", Healthy: false, FailingSince: now.Add(-2 * time.Minute), LastError: "429"},
		},
		GeneratedAt: now,
	})
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)

	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/api/v1/snapshot", nil))
	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Equal(t, "true", rec.Header().Get("X-Snapshot-Stale"))

	var decoded model.ClusterSnapshot
	require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &decoded))
	assert.Equal(t, model.SyncStatusStale, decoded.SyncStatus)
	require.Len(t, decoded.UnhealthyStreams, 1)

	// 4. Shutting down -> /readyz returns 503 even if snapshot was synced.
	prov.Set(model.ClusterSnapshot{ClusterName: "gpu-staging", SyncStatus: model.SyncStatusSynced})
	srv.MarkShuttingDown()
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/readyz", nil))
	assert.Equal(t, http.StatusServiceUnavailable, rec.Code)
}
