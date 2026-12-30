package consensus

import "sync"

// MemoryStorage is a thread-safe in-memory Storage implementation for tests.
type MemoryStorage struct {
	mu        sync.Mutex
	raftState []byte
	snapshot  []byte
}

func NewMemoryStorage() *MemoryStorage {
	return &MemoryStorage{}
}

func cloneBytes(orig []byte) []byte {
	if len(orig) == 0 {
		return nil
	}
	cp := make([]byte, len(orig))
	copy(cp, orig)
	return cp
}

func (m *MemoryStorage) SaveRaftState(state []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.raftState = cloneBytes(state)
	return nil
}

func (m *MemoryStorage) ReadRaftState() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneBytes(m.raftState), nil
}

func (m *MemoryStorage) SaveStateAndSnapshot(state []byte, snapshot []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.raftState = cloneBytes(state)
	m.snapshot = cloneBytes(snapshot)
	return nil
}

func (m *MemoryStorage) ReadSnapshot() ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return cloneBytes(m.snapshot), nil
}
