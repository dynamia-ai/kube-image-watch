package state

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"

	"github.com/dynamia-ai/kube-image-watch/internal/model"
)

// Store abstracts baseline state persistence.
type Store interface {
	Load(ctx context.Context) (model.PersistedState, bool, error)
	Save(ctx context.Context, state model.PersistedState) error
	Close() error
}

// NoopStore is an in-memory no-op StateStore used when state.file is unset.
type NoopStore struct{}

// NewNoopStore returns a NoopStore.
func NewNoopStore() *NoopStore {
	return &NoopStore{}
}

// Load always reports no persisted state.
func (*NoopStore) Load(context.Context) (model.PersistedState, bool, error) {
	return model.PersistedState{}, false, nil
}

// Save is a no-op.
func (*NoopStore) Save(context.Context, model.PersistedState) error {
	return nil
}

// Close is a no-op.
func (*NoopStore) Close() error {
	return nil
}

// ReadOnlyFileStore loads an existing state file without acquiring a writer lock and never writes to disk.
// It is used by watch --dry-run to isolate dry-run execution from a live writer instance.
type ReadOnlyFileStore struct {
	path string
}

// NewReadOnlyFileStore returns a ReadOnlyFileStore for path.
func NewReadOnlyFileStore(path string) *ReadOnlyFileStore {
	return &ReadOnlyFileStore{path: path}
}

// Load reads and decodes the persisted state file if present.
func (s *ReadOnlyFileStore) Load(_ context.Context) (model.PersistedState, bool, error) {
	return loadStateFromPath(s.path)
}

// Save is intentionally a no-op in dry-run mode.
func (*ReadOnlyFileStore) Save(context.Context, model.PersistedState) error {
	return nil
}

// Close is a no-op.
func (*ReadOnlyFileStore) Close() error {
	return nil
}

// FileStore persists baseline state atomically and enforces single-writer exclusivity via flock.
type FileStore struct {
	path     string
	lockPath string
	mu       sync.Mutex
	lockFile *os.File
}

// NewFileStore acquires an exclusive non-blocking flock on <path>.lock and returns a FileStore.
func NewFileStore(path string) (*FileStore, error) {
	cleanPath := filepath.Clean(path)
	dir := filepath.Dir(cleanPath)
	if err := os.MkdirAll(dir, 0o750); err != nil {
		return nil, fmt.Errorf("create state directory %q: %w", dir, err)
	}

	lockPath := cleanPath + ".lock"
	lf, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open state lock file %q: %w", lockPath, err)
	}

	if flockErr := unix.Flock(int(lf.Fd()), unix.LOCK_EX|unix.LOCK_NB); flockErr != nil {
		_ = lf.Close()
		if errors.Is(flockErr, unix.EWOULDBLOCK) || errors.Is(flockErr, unix.EAGAIN) {
			return nil, fmt.Errorf("state file %q is already locked by another kube-image-watch writer instance", cleanPath)
		}
		return nil, fmt.Errorf("acquire flock on %q: %w", lockPath, flockErr)
	}

	return &FileStore{
		path:     cleanPath,
		lockPath: lockPath,
		lockFile: lf,
	}, nil
}

// Load reads and parses the JSON state file if it exists.
func (fs *FileStore) Load(_ context.Context) (model.PersistedState, bool, error) {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	return loadStateFromPath(fs.path)
}

// Save writes PersistedState atomically via temporary file, fsync, and rename.
func (fs *FileStore) Save(_ context.Context, st model.PersistedState) error {
	fs.mu.Lock()
	defer fs.mu.Unlock()

	if fs.lockFile == nil {
		return errors.New("state file store is closed")
	}

	st.SchemaVersion = model.StateSchemaVersion
	model.SortWorkloadBaselines(st.Workloads)
	for i := range st.Workloads {
		model.SortContainerBaselines(st.Workloads[i].Containers)
	}
	model.SortHelmReleaseBaselines(st.HelmReleases)

	payload, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return fmt.Errorf("marshal persisted state: %w", err)
	}
	payload = append(payload, '\n')

	dir := filepath.Dir(fs.path)
	tmpFile, err := os.CreateTemp(dir, filepath.Base(fs.path)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temporary state file: %w", err)
	}
	tmpName := tmpFile.Name()
	cleanupTmp := func() {
		_ = os.Remove(tmpName)
	}

	if err := tmpFile.Chmod(0o600); err != nil {
		_ = tmpFile.Close()
		cleanupTmp()
		return fmt.Errorf("chmod temporary state file: %w", err)
	}
	if _, err := tmpFile.Write(payload); err != nil {
		_ = tmpFile.Close()
		cleanupTmp()
		return fmt.Errorf("write temporary state file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		cleanupTmp()
		return fmt.Errorf("fsync temporary state file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		cleanupTmp()
		return fmt.Errorf("close temporary state file: %w", err)
	}
	if err := os.Rename(tmpName, fs.path); err != nil {
		cleanupTmp()
		return fmt.Errorf("atomic rename state file to %q: %w", fs.path, err)
	}

	// Best-effort sync of parent directory entry.
	if dirFD, dirErr := os.Open(dir); dirErr == nil {
		_ = dirFD.Sync()
		_ = dirFD.Close()
	}
	return nil
}

// Close releases the exclusive file lock and closes the lock file descriptor.
func (fs *FileStore) Close() error {
	fs.mu.Lock()
	defer fs.mu.Unlock()
	if fs.lockFile == nil {
		return nil
	}
	_ = unix.Flock(int(fs.lockFile.Fd()), unix.LOCK_UN)
	err := fs.lockFile.Close()
	fs.lockFile = nil
	return err
}

func loadStateFromPath(path string) (model.PersistedState, bool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return model.PersistedState{}, false, nil
		}
		return model.PersistedState{}, false, fmt.Errorf("read state file %q: %w", path, err)
	}
	var st model.PersistedState
	if err := json.Unmarshal(raw, &st); err != nil {
		return model.PersistedState{}, false, fmt.Errorf("parse state file %q: %w", path, err)
	}
	return st, true, nil
}

// ValidatePersistedIdentity verifies schema version and cluster identity against the active cluster.
func ValidatePersistedIdentity(st model.PersistedState, current model.ClusterIdentity) error {
	if st.SchemaVersion != model.StateSchemaVersion {
		return fmt.Errorf("unsupported state schemaVersion %d (expected %d)", st.SchemaVersion, model.StateSchemaVersion)
	}
	if st.Cluster.Name != current.Name {
		return fmt.Errorf("state file cluster.name mismatch: persisted=%q, current=%q", st.Cluster.Name, current.Name)
	}
	persistedAPI := model.NormalizeAPIServer(st.Cluster.APIServer)
	currentAPI := model.NormalizeAPIServer(current.APIServer)
	if persistedAPI != currentAPI {
		return fmt.Errorf("state file cluster.apiServer mismatch: persisted=%q, current=%q", persistedAPI, currentAPI)
	}
	if st.Cluster.KubeSystemUID != "" && current.KubeSystemUID != "" && st.Cluster.KubeSystemUID != current.KubeSystemUID {
		return fmt.Errorf(
			"state file cluster.kubeSystemUID mismatch: persisted=%q, current=%q",
			st.Cluster.KubeSystemUID,
			current.KubeSystemUID,
		)
	}
	return nil
}
