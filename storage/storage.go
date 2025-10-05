package storage

import (
	"bytes"
	"context"
	"encoding/gob"
	"errors"
	"sync"

	badger "github.com/dgraph-io/badger/v4"
	"go.etcd.io/bbolt"
)

// ErrNotFound is returned when the requested key does not exist in the store.
var ErrNotFound = errors.New("storage: key not found")

const (
	boltKVBucket   = "kv"
	boltMetaBucket = "meta"
)

// StableState represents the persisted Raft metadata required for crash-
// recovery.
type StableState struct {
	Term     uint64
	VotedFor string
}

// Backend defines the operations required by the Raft node for storing
// replicated key/value data and Raft stable state.
type Backend interface {
	KVStore
	StableStore
}

// KVStore exposes the methods required to apply deterministic replicated
// commands to the state machine.
type KVStore interface {
	Set(ctx context.Context, key string, value []byte) error
	Get(ctx context.Context, key string) ([]byte, error)
	Delete(ctx context.Context, key string) error
	Snapshot(ctx context.Context) ([]byte, error)
	Restore(ctx context.Context, snapshot []byte) error
	Close() error
}

// StableStore handles persistence of Raft metadata such as current term and
// the candidate that received this node's vote in that term.
type StableStore interface {
	SaveState(ctx context.Context, state StableState) error
	LoadState(ctx context.Context) (StableState, error)
}

// MemoryBackend provides an in-memory implementation of Backend. It is safe
// for concurrent use and primarily suited for testing and ephemeral clusters.
type MemoryBackend struct {
	mu       sync.RWMutex
	data     map[string][]byte
	term     uint64
	votedFor string
}

// NewMemoryBackend constructs an empty MemoryBackend.
func NewMemoryBackend() *MemoryBackend {
	return &MemoryBackend{data: make(map[string][]byte)}
}

// Close implements KVStore.
func (m *MemoryBackend) Close() error { return nil }

// Set stores the provided key/value pair.
func (m *MemoryBackend) Set(_ context.Context, key string, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	buf := make([]byte, len(value))
	copy(buf, value)
	m.data[key] = buf
	return nil
}

// Get retrieves the value associated with key.
func (m *MemoryBackend) Get(_ context.Context, key string) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	val, ok := m.data[key]
	if !ok {
		return nil, ErrNotFound
	}
	buf := make([]byte, len(val))
	copy(buf, val)
	return buf, nil
}

// Delete removes the key/value pair if it exists.
func (m *MemoryBackend) Delete(_ context.Context, key string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.data, key)
	return nil
}

// Snapshot captures the full state of the in-memory key/value data.
func (m *MemoryBackend) Snapshot(_ context.Context) ([]byte, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	var buf bytes.Buffer
	enc := gob.NewEncoder(&buf)
	if err := enc.Encode(m.data); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Restore resets the in-memory state using the provided snapshot bytes.
func (m *MemoryBackend) Restore(_ context.Context, snapshot []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	dec := gob.NewDecoder(bytes.NewReader(snapshot))
	state := make(map[string][]byte)
	if err := dec.Decode(&state); err != nil {
		return err
	}
	m.data = state
	return nil
}

// SaveState persists the Raft stable state.
func (m *MemoryBackend) SaveState(_ context.Context, state StableState) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	m.term = state.Term
	m.votedFor = state.VotedFor
	return nil
}

// LoadState retrieves the previously stored stable state.
func (m *MemoryBackend) LoadState(_ context.Context) (StableState, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()

	return StableState{Term: m.term, VotedFor: m.votedFor}, nil
}

// BoltBackend implements Backend backed by BoltDB. It maintains two buckets:
// one for key/value entries and one for Raft metadata.
type BoltBackend struct {
	db *bbolt.DB
}

// NewBoltBackend opens or creates a BoltDB database at the given path.
func NewBoltBackend(path string) (*BoltBackend, error) {
	db, err := bbolt.Open(path, 0o600, nil)
	if err != nil {
		return nil, err
	}

	if err := db.Update(func(tx *bbolt.Tx) error {
		if _, err := tx.CreateBucketIfNotExists([]byte(boltKVBucket)); err != nil {
			return err
		}
		if _, err := tx.CreateBucketIfNotExists([]byte(boltMetaBucket)); err != nil {
			return err
		}
		return nil
	}); err != nil {
		db.Close()
		return nil, err
	}

	return &BoltBackend{db: db}, nil
}

// Close closes the underlying Bolt database.
func (b *BoltBackend) Close() error {
	return b.db.Close()
}

// Set implements KVStore using Bolt's transactional semantics.
func (b *BoltBackend) Set(ctx context.Context, key string, value []byte) error {
	return b.db.Update(func(tx *bbolt.Tx) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		bucket := tx.Bucket([]byte(boltKVBucket))
		buf := make([]byte, len(value))
		copy(buf, value)
		return bucket.Put([]byte(key), buf)
	})
}

// Get fetches a value from Bolt.
func (b *BoltBackend) Get(ctx context.Context, key string) ([]byte, error) {
	var result []byte
	err := b.db.View(func(tx *bbolt.Tx) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		bucket := tx.Bucket([]byte(boltKVBucket))
		val := bucket.Get([]byte(key))
		if val == nil {
			return ErrNotFound
		}
		result = append([]byte(nil), val...)
		return nil
	})
	return result, err
}

// Delete removes the key/value pair from Bolt.
func (b *BoltBackend) Delete(ctx context.Context, key string) error {
	return b.db.Update(func(tx *bbolt.Tx) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		bucket := tx.Bucket([]byte(boltKVBucket))
		return bucket.Delete([]byte(key))
	})
}

// Snapshot produces a consistent snapshot of all key/value pairs by iterating
// through the bucket and encoding it via gob.
func (b *BoltBackend) Snapshot(ctx context.Context) ([]byte, error) {
	var buf bytes.Buffer
	err := b.db.View(func(tx *bbolt.Tx) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		bucket := tx.Bucket([]byte(boltKVBucket))
		tmp := make(map[string][]byte)
		if err := bucket.ForEach(func(k, v []byte) error {
			select {
			case <-ctx.Done():
				return ctx.Err()
			default:
			}
			tmp[string(k)] = append([]byte(nil), v...)
			return nil
		}); err != nil {
			return err
		}
		enc := gob.NewEncoder(&buf)
		return enc.Encode(tmp)
	})
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Restore replaces the persisted state with the given snapshot bytes.
func (b *BoltBackend) Restore(ctx context.Context, snapshot []byte) error {
	state := make(map[string][]byte)
	if err := gob.NewDecoder(bytes.NewReader(snapshot)).Decode(&state); err != nil {
		return err
	}

	return b.db.Update(func(tx *bbolt.Tx) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		bucket := tx.Bucket([]byte(boltKVBucket))
		if err := bucket.ForEach(func(k, _ []byte) error {
			return bucket.Delete(k)
		}); err != nil {
			return err
		}
		for k, v := range state {
			if err := bucket.Put([]byte(k), v); err != nil {
				return err
			}
		}
		return nil
	})
}

// SaveState writes the stable Raft metadata into Bolt.
func (b *BoltBackend) SaveState(ctx context.Context, state StableState) error {
	return b.db.Update(func(tx *bbolt.Tx) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		bucket := tx.Bucket([]byte(boltMetaBucket))
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(state); err != nil {
			return err
		}
		return bucket.Put([]byte("state"), buf.Bytes())
	})
}

// LoadState returns the last persisted stable state from Bolt.
func (b *BoltBackend) LoadState(ctx context.Context) (StableState, error) {
	var state StableState
	err := b.db.View(func(tx *bbolt.Tx) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		bucket := tx.Bucket([]byte(boltMetaBucket))
		val := bucket.Get([]byte("state"))
		if val == nil {
			state = StableState{}
			return nil
		}
		return gob.NewDecoder(bytes.NewReader(val)).Decode(&state)
	})
	return state, err
}

// BadgerBackend provides a BadgerDB-backed implementation of Backend.
type BadgerBackend struct {
	db *badger.DB
}

// NewBadgerBackend initializes a Badger database at the provided directory.
func NewBadgerBackend(path string) (*BadgerBackend, error) {
	opts := badger.DefaultOptions(path)
	opts.Logger = nil
	db, err := badger.Open(opts)
	if err != nil {
		return nil, err
	}
	return &BadgerBackend{db: db}, nil
}

// Close closes the Badger database.
func (b *BadgerBackend) Close() error {
	return b.db.Close()
}

// Set writes key/value pairs to Badger.
func (b *BadgerBackend) Set(ctx context.Context, key string, value []byte) error {
	return b.db.Update(func(txn *badger.Txn) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		return txn.Set([]byte(key), append([]byte(nil), value...))
	})
}

// Get reads values from Badger.
func (b *BadgerBackend) Get(ctx context.Context, key string) ([]byte, error) {
	var result []byte
	err := b.db.View(func(txn *badger.Txn) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		item, err := txn.Get([]byte(key))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				return ErrNotFound
			}
			return err
		}
		return item.Value(func(v []byte) error {
			result = append([]byte(nil), v...)
			return nil
		})
	})
	return result, err
}

// Delete removes key/value pairs from Badger.
func (b *BadgerBackend) Delete(ctx context.Context, key string) error {
	return b.db.Update(func(txn *badger.Txn) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		return txn.Delete([]byte(key))
	})
}

// Snapshot iterates through Badger and encodes key/value pairs via gob.
func (b *BadgerBackend) Snapshot(ctx context.Context) ([]byte, error) {
	var buf bytes.Buffer
	tmp := make(map[string][]byte)
	err := b.db.View(func(txn *badger.Txn) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		iter := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iter.Close()
		for iter.Rewind(); iter.Valid(); iter.Next() {
			item := iter.Item()
			k := append([]byte(nil), item.Key()...)
			if err := item.Value(func(v []byte) error {
				tmp[string(k)] = append([]byte(nil), v...)
				return nil
			}); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	if err := gob.NewEncoder(&buf).Encode(tmp); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

// Restore loads snapshot bytes into Badger, replacing existing data.
func (b *BadgerBackend) Restore(ctx context.Context, snapshot []byte) error {
	state := make(map[string][]byte)
	if err := gob.NewDecoder(bytes.NewReader(snapshot)).Decode(&state); err != nil {
		return err
	}

	if err := b.db.DropAll(); err != nil {
		return err
	}

	return b.db.Update(func(txn *badger.Txn) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		for k, v := range state {
			if err := txn.Set([]byte(k), v); err != nil {
				return err
			}
		}
		return nil
	})
}

// SaveState stores metadata keys as dedicated entries in Badger.
func (b *BadgerBackend) SaveState(ctx context.Context, state StableState) error {
	return b.db.Update(func(txn *badger.Txn) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		var buf bytes.Buffer
		if err := gob.NewEncoder(&buf).Encode(state); err != nil {
			return err
		}
		return txn.Set([]byte("raft_state"), buf.Bytes())
	})
}

// LoadState retrieves metadata from Badger.
func (b *BadgerBackend) LoadState(ctx context.Context) (StableState, error) {
	var state StableState
	err := b.db.View(func(txn *badger.Txn) error {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		item, err := txn.Get([]byte("raft_state"))
		if err != nil {
			if errors.Is(err, badger.ErrKeyNotFound) {
				state = StableState{}
				return nil
			}
			return err
		}
		return item.Value(func(v []byte) error {
			return gob.NewDecoder(bytes.NewReader(v)).Decode(&state)
		})
	})
	return state, err
}
