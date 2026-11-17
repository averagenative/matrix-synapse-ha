package leadership

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// StateSchemaVersion is the state file format this build writes.
const StateSchemaVersion = 1

// StateFileName is the name of the state file inside the state directory.
const StateFileName = "state.json"

// Store persists a node's State in one file.
type Store struct {
	path string
}

// NewStore returns a Store that keeps its file in dir.
func NewStore(dir string) *Store {
	return &Store{path: filepath.Join(dir, StateFileName)}
}

// Path returns the state file location.
func (s *Store) Path() string { return s.path }

// Load reads the state.
//
// A missing file yields an uninitialized state and a nil error: that is a
// node that has never joined a cluster. A file that exists but cannot be
// used (unreadable, malformed, unknown role, newer schema) yields an
// uninitialized state together with an error describing the problem, so the
// caller keeps Synapse down and can show the operator why.
func (s *Store) Load() (State, error) {
	blank := State{Version: StateSchemaVersion, Role: RoleUninitialized}

	data, err := os.ReadFile(s.path)
	if errors.Is(err, fs.ErrNotExist) {
		return blank, nil
	}
	if err != nil {
		return blank, fmt.Errorf("read state file: %w", err)
	}

	var st State
	if err := json.Unmarshal(data, &st); err != nil {
		return blank, fmt.Errorf("state file %s is corrupt: %w", s.path, err)
	}
	if st.Version > StateSchemaVersion {
		return blank, fmt.Errorf("state file %s has schema version %d, newer than this build supports (%d); upgrade synha",
			s.path, st.Version, StateSchemaVersion)
	}
	if st.Version < 1 {
		return blank, fmt.Errorf("state file %s has no valid schema version", s.path)
	}
	if !st.Role.Valid() {
		return blank, fmt.Errorf("state file %s has unknown role %q", s.path, st.Role)
	}
	if st.Role != RoleUninitialized && st.Epoch == 0 {
		return blank, fmt.Errorf("state file %s has role %q with epoch 0", s.path, st.Role)
	}
	return st, nil
}

// Save writes the state so that a crash at any moment leaves either the old
// file or the new one, never a partial file: write a temporary file, fsync
// it, rename it over the target, then fsync the directory so the rename
// itself is durable.
func (s *Store) Save(st State) error {
	st.Version = StateSchemaVersion
	data, err := json.MarshalIndent(st, "", "  ")
	if err != nil {
		return fmt.Errorf("encode state: %w", err)
	}
	data = append(data, '\n')

	dir := filepath.Dir(s.path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create state directory: %w", err)
	}

	tmp, err := os.CreateTemp(dir, StateFileName+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temporary state file: %w", err)
	}
	tmpName := tmp.Name()
	committed := false
	defer func() {
		if !committed {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()

	if _, err := tmp.Write(data); err != nil {
		return fmt.Errorf("write state: %w", err)
	}
	if err := tmp.Chmod(0o600); err != nil {
		return fmt.Errorf("set state file mode: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		return fmt.Errorf("sync state file: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close state file: %w", err)
	}
	if err := os.Rename(tmpName, s.path); err != nil {
		return fmt.Errorf("replace state file: %w", err)
	}
	committed = true

	d, err := os.Open(dir) // #nosec G304 -- the configured state directory
	if err != nil {
		return fmt.Errorf("open state directory: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync state directory: %w", err)
	}
	return nil
}
