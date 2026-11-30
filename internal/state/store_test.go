package state_test

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
	"github.com/dynamia-ai/kube-image-watch/internal/state"
)

func TestFileStoreAtomicSaveFlockAndDryRunIsolation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	statePath := filepath.Join(dir, "state.json")

	store1, err := state.NewFileStore(statePath)
	require.NoError(t, err)
	defer func() { _ = store1.Close() }()

	// Second writer instance MUST fail fast on non-blocking flock.
	_, err = state.NewFileStore(statePath)
	require.ErrorContains(t, err, "already locked")

	// Dry-run ReadOnlyFileStore MUST succeed even while store1 holds flock, and Save MUST NOT mutate disk!
	roStore := state.NewReadOnlyFileStore(statePath)
	_, exists, err := roStore.Load(ctx)
	require.NoError(t, err)
	assert.False(t, exists)

	id := model.ClusterIdentity{
		Name:          "gpu-staging",
		Context:       "gpu-staging",
		APIServer:     "https://10.0.0.1:6443/",
		KubeSystemUID: "uid-kube-system-1",
	}
	persisted := model.PersistedState{
		SchemaVersion:      model.StateSchemaVersion,
		Cluster:            id,
		TargetsFingerprint: "sha256:abc",
		UpdatedAt:          time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC),
		Workloads: []model.WorkloadBaseline{
			{
				Key: model.WorkloadKey{Namespace: "ns1", Kind: model.KindDeployment, Name: "app"},
				UID: "u1",
				Containers: []model.ContainerBaseline{
					{Name: "web", SpecImage: "app:v1", LastKnownDigests: []string{"sha256:111"}},
				},
			},
		},
	}
	require.NoError(t, store1.Save(ctx, persisted))

	// Dry-run loads store1's persisted state and does NOT overwrite it on Save.
	loadedRO, exists, err := roStore.Load(ctx)
	require.NoError(t, err)
	require.True(t, exists)
	assert.Equal(t, "u1", loadedRO.Workloads[0].UID)

	mutated := loadedRO
	mutated.Workloads[0].UID = "dry-run-mutated"
	require.NoError(t, roStore.Save(ctx, mutated))

	reloaded, exists, err := store1.Load(ctx)
	require.NoError(t, err)
	require.True(t, exists)
	assert.Equal(t, "u1", reloaded.Workloads[0].UID)

	// Identity verification checks normalized APIServer and kubeSystemUID.
	require.NoError(t, state.ValidatePersistedIdentity(reloaded, model.ClusterIdentity{
		Name:          "gpu-staging",
		APIServer:     "https://10.0.0.1:6443",
		KubeSystemUID: "uid-kube-system-1",
	}))
	require.ErrorContains(t, state.ValidatePersistedIdentity(reloaded, model.ClusterIdentity{
		Name:      "gpu-staging",
		APIServer: "https://10.0.0.2:6443",
	}), "apiServer mismatch")
	require.ErrorContains(t, state.ValidatePersistedIdentity(reloaded, model.ClusterIdentity{
		Name:          "gpu-staging",
		APIServer:     "https://10.0.0.1:6443",
		KubeSystemUID: "uid-different",
	}), "kubeSystemUID mismatch")
}
