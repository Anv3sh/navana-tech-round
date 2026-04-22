package store

import (
	"sync"

	"github.com/Anv3sh/navana-tech-round/model"
	// "gorm.io/gorm/logger"
)

// CheckResult is returned by Cache.Check.
type CheckResult int

const (
	ResultNotFound  CheckResult = iota
	ResultDuplicate             // same (source, event_id) AND same payload hash
	ResultConflict              // same (source, event_id) BUT different payload hash
)

// keyedMutex provides per-key locking backed by a sync.Map of *sync.Mutex.
// It ensures that two goroutines racing on the same key are serialised
// without blocking goroutines working on different keys.
type keyedMutex struct {
	m sync.Map // map[string]*sync.Mutex
}

func (km *keyedMutex) Lock(key string) {
	mu, _ := km.m.LoadOrStore(key, &sync.Mutex{})
	mu.(*sync.Mutex).Lock()
}

func (km *keyedMutex) Unlock(key string) {
	if mu, ok := km.m.Load(key); ok {
		mu.(*sync.Mutex).Unlock()
	}
}

// Cache is a thread-safe in-memory store of EventRecords.
type Cache struct {
	mu       sync.RWMutex
	records  map[string]*model.EventRecord
	keyLocks keyedMutex
}

// NewCache returns an empty Cache.
func NewCache() *Cache {
	return &Cache{records: make(map[string]*model.EventRecord)}
}

// Seed populates the cache from a slice loaded from the CSV store.
func (c *Cache) Seed(records []*model.EventRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, r := range records {
		c.records[model.CacheKey(r.Source, r.EventID)] = r
	}
}

// LockKey acquires the per-key mutex. The caller must call UnlockKey when done.
// This serialises concurrent requests for the same (source, event_id).
func (c *Cache) LockKey(key string) {
	c.keyLocks.Lock(key)
}

// UnlockKey releases the per-key mutex.
func (c *Cache) UnlockKey(key string) {
	c.keyLocks.Unlock(key)
}

// Check looks up a key and compares the payload hash.
// Must be called while holding the per-key lock.
func (c *Cache) Check(key, payloadHash string) (CheckResult, *model.EventRecord) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	rec, ok := c.records[key]
	if !ok {
		// logger.Printf("cache miss for key %s", key, "source", rec.Source, "event_id", rec.EventID)
		return ResultNotFound, nil
	}
	// if rec.PayloadHash == payloadHash {
	// 	return ResultDuplicate, rec
	// }
	return ResultConflict, rec
}

// Insert stores a record in the cache.
// Must be called while holding the per-key lock.
func (c *Cache) Insert(key string, rec *model.EventRecord) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.records[key] = rec
}

// Get returns the stored record for a key, or nil if not found.
// Safe for concurrent use without holding the per-key lock.
func (c *Cache) Get(key string) *model.EventRecord {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.records[key]
}
