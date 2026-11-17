package leadership

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

// ErrTransition is wrapped by every error that reports a role change the
// current state does not allow.
var ErrTransition = errors.New("leadership transition not allowed")

// Manual is the leadership provider for clusters without a witness.
//
// A node's role changes only through the methods below, each of which
// corresponds to an operator command or to self-demotion required by
// fencing. Manual never promotes a node on its own.
//
// Every change is written to the Store before it becomes visible through
// Current or Watch, so the node never acts on a role it could forget.
type Manual struct {
	store  *Store
	nodeID string
	now    func() time.Time

	mu       sync.Mutex
	state    State
	loadErr  error
	watchers map[int]chan State
	nextID   int
}

var _ Provider = (*Manual)(nil)

// NewManual loads the node's state from store. A missing or unusable state
// file leaves the node uninitialized; LoadError says why, if there is a
// reason beyond the file not existing.
func NewManual(store *Store, nodeID string) *Manual {
	m := &Manual{
		store:    store,
		nodeID:   nodeID,
		now:      time.Now,
		watchers: make(map[int]chan State),
	}
	m.state, m.loadErr = store.Load()
	if m.loadErr == nil && m.state.Role != RoleUninitialized && m.state.NodeID != nodeID {
		m.loadErr = fmt.Errorf("state file %s belongs to node %q, but this node is configured as %q",
			store.Path(), m.state.NodeID, nodeID)
		m.state = State{Version: StateSchemaVersion, Role: RoleUninitialized}
	}
	m.state.NodeID = nodeID
	return m
}

// LoadError reports why the state file could not be used at startup, or nil.
func (m *Manual) LoadError() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.loadErr
}

// Current implements Provider.
func (m *Manual) Current() State {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state
}

// Watch implements Provider.
func (m *Manual) Watch() (<-chan State, func()) {
	m.mu.Lock()
	defer m.mu.Unlock()
	id := m.nextID
	m.nextID++
	ch := make(chan State, 1)
	m.watchers[id] = ch
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			m.mu.Lock()
			defer m.mu.Unlock()
			delete(m.watchers, id)
		})
	}
}

// Init makes an uninitialized node the first leader, at epoch 1.
func (m *Manual) Init() (State, error) {
	return m.transition("init", func(s State) (State, error) {
		if s.Role != RoleUninitialized {
			return s, fmt.Errorf("node already has cluster state (role %s, epoch %d)", s.Role, s.Epoch)
		}
		if m.loadErr != nil {
			return s, fmt.Errorf("existing state file is unusable, refusing to overwrite it: %w", m.loadErr)
		}
		s.Role, s.Epoch = RoleLeader, 1
		return s, nil
	})
}

// Join makes an uninitialized node a standby at the leader's epoch.
func (m *Manual) Join(leaderEpoch uint64) (State, error) {
	return m.transition("join", func(s State) (State, error) {
		if s.Role != RoleUninitialized {
			return s, fmt.Errorf("node already has cluster state (role %s, epoch %d)", s.Role, s.Epoch)
		}
		if m.loadErr != nil {
			return s, fmt.Errorf("existing state file is unusable, refusing to overwrite it: %w", m.loadErr)
		}
		if leaderEpoch == 0 {
			return s, errors.New("leader epoch must be at least 1")
		}
		s.Role, s.Epoch = RoleStandby, leaderEpoch
		return s, nil
	})
}

// Promote makes this node the leader in a new epoch.
//
// It is allowed from standby, and from demoting so that an operator can
// recover a node that crashed in the middle of a switchover. clusterEpoch is
// the highest epoch the caller knows of anywhere in the cluster; the new
// epoch is one more than the higher of that and the node's own.
func (m *Manual) Promote(clusterEpoch uint64) (State, error) {
	return m.transition("promote", func(s State) (State, error) {
		switch s.Role {
		case RoleStandby, RoleDemoting:
		case RoleLeader:
			return s, errors.New("node is already leader")
		default:
			return s, fmt.Errorf("role %s cannot be promoted", s.Role)
		}
		s.Role = RoleLeader
		s.Epoch = max(s.Epoch, clusterEpoch) + 1
		return s, nil
	})
}

// BeginDemote moves a leader to demoting in its current epoch. It is the
// point of no return in a planned switchover.
func (m *Manual) BeginDemote() (State, error) {
	return m.transition("begin demote", func(s State) (State, error) {
		if s.Role != RoleLeader {
			return s, fmt.Errorf("role %s is not leader", s.Role)
		}
		s.Role = RoleDemoting
		return s, nil
	})
}

// BecomeStandby records that the node is now a standby of a leader at the
// given epoch. It completes a demotion, and it is how rejoin returns a
// former leader to the cluster. A leader must go through demoting first.
func (m *Manual) BecomeStandby(leaderEpoch uint64) (State, error) {
	return m.transition("become standby", func(s State) (State, error) {
		switch s.Role {
		case RoleDemoting, RoleStandby:
		default:
			return s, fmt.Errorf("role %s cannot become standby directly", s.Role)
		}
		if leaderEpoch < s.Epoch {
			return s, fmt.Errorf("leader epoch %d is lower than this node's epoch %d", leaderEpoch, s.Epoch)
		}
		s.Role, s.Epoch = RoleStandby, leaderEpoch
		return s, nil
	})
}

// Observe records an epoch seen elsewhere in the cluster, from the peer or
// from a leader record.
//
// A higher epoch is adopted. If this node was leader, it has been
// superseded: it becomes demoting at the higher epoch, durably, before this
// method returns, and superseded is true. The caller must then stop Synapse
// and make Postgres non-writable. An equal or lower epoch changes nothing.
func (m *Manual) Observe(epoch uint64) (st State, superseded bool, err error) {
	st, err = m.transition("observe", func(s State) (State, error) {
		if s.Role == RoleUninitialized || epoch <= s.Epoch {
			return s, nil
		}
		if s.Role == RoleLeader {
			s.Role = RoleDemoting
			superseded = true
		}
		s.Epoch = epoch
		return s, nil
	})
	if err != nil {
		superseded = false
	}
	return st, superseded, err
}

// transition applies fn to the current state. If the result differs it is
// persisted and then published; if persisting fails the state is unchanged.
func (m *Manual) transition(name string, fn func(State) (State, error)) (State, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	next, err := fn(m.state)
	if err != nil {
		return m.state, fmt.Errorf("%s: %w: %w", name, ErrTransition, err)
	}
	if next.Role == m.state.Role && next.Epoch == m.state.Epoch {
		return m.state, nil
	}
	if next.Epoch < m.state.Epoch {
		// Defence in depth: no transition may ever lower the epoch.
		return m.state, fmt.Errorf("%s: %w: epoch would decrease from %d to %d", name, ErrTransition, m.state.Epoch, next.Epoch)
	}

	next.NodeID = m.nodeID
	next.UpdatedAt = m.now().UTC()
	if err := m.store.Save(next); err != nil {
		return m.state, fmt.Errorf("%s: persist state: %w", name, err)
	}
	m.state = next
	m.loadErr = nil
	m.publish(next)
	return next, nil
}

// publish delivers st to every watcher, replacing an undelivered older
// state. The caller holds m.mu.
func (m *Manual) publish(st State) {
	for _, ch := range m.watchers {
		select {
		case <-ch:
		default:
		}
		ch <- st
	}
}
