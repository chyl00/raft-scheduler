package storage

import (
	"bytes"
	"errors"
	"os"

	"github.com/dgraph-io/badger/v4"
)

var (
	keyRaftState = []byte("__sys__/raft/state")
	keySnapshot  = []byte("__sys__/raft/snapshot")
)

// BadgerStore provides embedded durable persistence backed by BadgerDB v4.
// It implements consensus.Storage as well as prefix-scan KV operations for the scheduler.
type BadgerStore struct {
	db *badger.DB
}

// OpenBadger opens or creates a BadgerDB directory at dir.
func OpenBadger(dir string) (*BadgerStore, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	opts := badger.DefaultOptions(dir).WithLogger(nil)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &BadgerStore{db: db}, nil
}

// Close flushes and closes the underlying BadgerDB instance.
func (s *BadgerStore) Close() error {
	return s.db.Close()
}

// DB exposes the underlying BadgerDB handle for advanced atomic transactions.
func (s *BadgerStore) DB() *badger.DB {
	return s.db
}

// SaveRaftState durably writes serialized Raft state.
func (s *BadgerStore) SaveRaftState(state []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(keyRaftState, cloneBytes(state))
	})
}

// ReadRaftState loads serialized Raft state, returning nil if absent.
func (s *BadgerStore) ReadRaftState() ([]byte, error) {
	return s.Get(keyRaftState)
}

// SaveStateAndSnapshot atomically persists both Raft state and state machine snapshot.
func (s *BadgerStore) SaveStateAndSnapshot(state []byte, snapshot []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Set(keyRaftState, cloneBytes(state)); err != nil {
			return err
		}
		return txn.Set(keySnapshot, cloneBytes(snapshot))
	})
}

// ReadSnapshot loads the latest snapshot bytes, returning nil if absent.
func (s *BadgerStore) ReadSnapshot() ([]byte, error) {
	return s.Get(keySnapshot)
}

// Get retrieves a value copy by key, returning nil, nil if not found.
func (s *BadgerStore) Get(key []byte) ([]byte, error) {
	var val []byte
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if errors.Is(err, badger.ErrKeyNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		val, err = item.ValueCopy(nil)
		return err
	})
	return val, err
}

// Put writes a key/value pair durably.
func (s *BadgerStore) Put(key, value []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, cloneBytes(value))
	})
}

// Delete removes a key durably.
func (s *BadgerStore) Delete(key []byte) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Delete(key)
	})
}

// KV represents a key/value pair returned from prefix scans.
type KV struct {
	Key   []byte
	Value []byte
}

// ScanPrefix returns up to limit entries matching prefix in lexicographical order.
// If limit <= 0, all matching entries are returned.
func (s *BadgerStore) ScanPrefix(prefix []byte, limit int) ([]KV, error) {
	var results []KV
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			k := item.KeyCopy(nil)
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			results = append(results, KV{Key: k, Value: v})
			if limit > 0 && len(results) >= limit {
				break
			}
		}
		return nil
	})
	return results, err
}

// ScanRange returns up to limit entries where prefix <= key <= upperBound.
func (s *BadgerStore) ScanRange(prefix, upperBound []byte, limit int) ([]KV, error) {
	var results []KV
	err := s.db.View(func(txn *badger.Txn) error {
		opts := badger.DefaultIteratorOptions
		opts.Prefix = prefix
		it := txn.NewIterator(opts)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			k := item.KeyCopy(nil)
			if bytes.Compare(k, upperBound) > 0 {
				break
			}
			v, err := item.ValueCopy(nil)
			if err != nil {
				return err
			}
			results = append(results, KV{Key: k, Value: v})
			if limit > 0 && len(results) >= limit {
				break
			}
		}
		return nil
	})
	return results, err
}

func cloneBytes(orig []byte) []byte {
	if len(orig) == 0 {
		return nil
	}
	cp := make([]byte, len(orig))
	copy(cp, orig)
	return cp
}
