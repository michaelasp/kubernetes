/*
Copyright The Kubernetes Authors.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package cache

import (
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/apimachinery/pkg/util/sets"
	clientgofeaturegate "k8s.io/client-go/features"
	"k8s.io/utils/third_party/forked/golang/btree"
	utiltrace "k8s.io/utils/trace"
)

const (
	locklessStoreDegree = 16
	// A run of entries sharing an index value longer than this is skipped with a seek
	// when listing index values.
	locklessIndexValueSeekThreshold = 64
)

type locklessItem struct {
	key string
	obj interface{}
}

// locklessIndexEntry is ordered by (value, key), so the keys of one index value form a
// contiguous range. It carries the object so index reads need no lookup per key.
type locklessIndexEntry struct {
	value, key string
	obj        interface{}
}

func locklessItemLess(a, b locklessItem) bool {
	return a.key < b.key
}

func locklessIndexEntryLess(a, b locklessIndexEntry) bool {
	if a.value != b.value {
		return a.value < b.value
	}
	return a.key < b.key
}

// locklessSnapshot is immutable once published.
type locklessSnapshot struct {
	items    *btree.BTree[locklessItem]
	indexers Indexers
	indexes  map[string]*btree.BTree[locklessIndexEntry]
	rv       string
}

// locklessStore implements ThreadSafeStore without read locks. Readers load an immutable
// snapshot. Writers are serialized, modify a copy-on-write clone of the snapshot and
// publish it atomically, so a write that panics leaves the store unchanged.
type locklessStore struct {
	writeLock sync.Mutex
	snapshot  atomic.Pointer[locklessSnapshot]
	degree    int
	metrics   *storeMetrics
}

var _ ThreadSafeStoreWithTransaction = &locklessStore{}

func newLocklessStore(indexers Indexers, metrics *storeMetrics, degree int) *locklessStore {
	s := &locklessStore{degree: degree, metrics: metrics}
	// Cloned because snapshots share the map and it must never change.
	s.snapshot.Store(s.newSnapshot(maps.Clone(indexers), ""))
	return s
}

func (s *locklessStore) newSnapshot(indexers Indexers, rv string) *locklessSnapshot {
	if indexers == nil {
		indexers = Indexers{}
	}
	snap := &locklessSnapshot{
		items:    btree.New(s.degree, locklessItemLess),
		indexers: indexers,
		indexes:  make(map[string]*btree.BTree[locklessIndexEntry], len(indexers)),
		rv:       rv,
	}
	for name := range indexers {
		snap.indexes[name] = btree.New(s.degree, locklessIndexEntryLess)
	}
	return snap
}

// begin returns a private clone of the current snapshot. writeLock must be held.
func (s *locklessStore) begin() *locklessSnapshot {
	cur := s.snapshot.Load()
	next := &locklessSnapshot{
		// Clone only swaps the copy-on-write context of cur's trees, which readers never touch.
		items:    cur.items.Clone(),
		indexers: cur.indexers,
		indexes:  make(map[string]*btree.BTree[locklessIndexEntry], len(cur.indexes)),
		rv:       cur.rv,
	}
	for name, index := range cur.indexes {
		next.indexes[name] = index.Clone()
	}
	return next
}

func (s *locklessStore) setRV(snap *locklessSnapshot, rv string, rvInt int64, parseErr error) {
	snap.rv = rv
	if parseErr == nil {
		s.metrics.storeResourceVersion.Set(float64(rvInt))
	}
}

func (snap *locklessSnapshot) update(key string, obj interface{}) {
	old, _ := snap.items.ReplaceOrInsert(locklessItem{key: key, obj: obj})
	for name, index := range snap.indexes {
		updateLocklessIndex(name, snap.indexers[name], index, old.obj, obj, key)
	}
}

func (snap *locklessSnapshot) delete(key string) {
	old, existed := snap.items.Delete(locklessItem{key: key})
	if !existed {
		return
	}
	for name, index := range snap.indexes {
		updateLocklessIndex(name, snap.indexers[name], index, old.obj, nil, key)
	}
}

func updateLocklessIndex(name string, indexFunc IndexFunc, index *btree.BTree[locklessIndexEntry], oldObj, newObj interface{}, key string) {
	var oldValues, newValues []string
	var err error
	if oldObj != nil {
		oldValues, err = indexFunc(oldObj)
		if err != nil {
			panic(fmt.Errorf("unable to calculate an index entry for key %q on index %q: %w", key, name, err))
		}
	}
	if newObj != nil {
		newValues, err = indexFunc(newObj)
		if err != nil {
			panic(fmt.Errorf("unable to calculate an index entry for key %q on index %q: %w", key, name, err))
		}
	}
	if !slices.Equal(oldValues, newValues) {
		var keep sets.Set[string]
		if len(oldValues)*len(newValues) > 64 {
			keep = sets.New(newValues...)
		}
		for _, value := range oldValues {
			if keep.Has(value) || (keep == nil && slices.Contains(newValues, value)) {
				continue
			}
			index.Delete(locklessIndexEntry{value: value, key: key})
		}
	}
	// Entries of unchanged values are replaced too, they carry the object.
	for _, value := range newValues {
		index.ReplaceOrInsert(locklessIndexEntry{value: value, key: key, obj: newObj})
	}
}

func (s *locklessStore) Add(key string, obj interface{}) {
	s.Update(key, obj)
}

func (s *locklessStore) Update(key string, obj interface{}) {
	rv, rvErr := rvFromObject(obj)
	rvInt, parseErr := parseRVForMetricsWithTruncation(rv)
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	next := s.begin()
	next.update(key, obj)
	if rvErr == nil {
		s.setRV(next, rv, rvInt, parseErr)
	}
	s.snapshot.Store(next)
}

func (s *locklessStore) Delete(key string) {
	s.DeleteWithObject(key, nil)
}

func (s *locklessStore) DeleteWithObject(key string, obj interface{}) {
	var rv string
	var rvInt int64
	var rvErr, parseErr error
	if obj != nil {
		rv, rvErr = rvFromObject(obj)
		rvInt, parseErr = parseRVForMetricsWithTruncation(rv)
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	next := s.begin()
	next.delete(key)
	if obj != nil && rvErr == nil {
		s.setRV(next, rv, rvInt, parseErr)
	}
	s.snapshot.Store(next)
}

func (s *locklessStore) Transaction(txns ...ThreadSafeStoreTransaction) {
	if len(txns) == 0 {
		return
	}
	finalObj := txns[len(txns)-1].Object
	rv, rvErr := rvFromObject(finalObj)
	rvInt, parseErr := parseRVForMetricsWithTruncation(rv)
	// Only the last write of a key is applied, which avoids indexing objects that are
	// overwritten within the same transaction.
	lastWrite := make(map[string]int, len(txns))
	for i, txn := range txns {
		lastWrite[txn.Key] = i
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	trace := utiltrace.New("LocklessStore Transaction Process",
		utiltrace.Field{Key: "Size", Value: len(txns)},
		utiltrace.Field{Key: "Reason", Value: "Slow batch process due to too many items"})
	defer trace.LogIfLong(min(500*time.Millisecond*time.Duration(len(txns)), 5*time.Second))

	next := s.begin()
	for i, txn := range txns {
		if lastWrite[txn.Key] != i {
			continue
		}
		switch txn.Type {
		case TransactionTypeAdd, TransactionTypeUpdate:
			next.update(txn.Key, txn.Object)
		case TransactionTypeDelete:
			next.delete(txn.Key)
		}
	}
	if rvErr == nil {
		s.setRV(next, rv, rvInt, parseErr)
	}
	s.snapshot.Store(next)
}

func (s *locklessStore) Replace(items map[string]interface{}, resourceVersion string) {
	var rvInt int64
	var parseErr error
	if resourceVersion != "" {
		rvInt, parseErr = parseRVForMetricsWithTruncation(resourceVersion)
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	next := s.newSnapshot(s.snapshot.Load().indexers, "")
	for key, obj := range items {
		next.update(key, obj)
	}
	s.setRV(next, resourceVersion, rvInt, parseErr)
	s.snapshot.Store(next)
}

func (s *locklessStore) Bookmark(rv string) {
	var rvInt int64
	var parseErr error
	if rv != "" {
		rvInt, parseErr = parseRVForMetricsWithTruncation(rv)
	}
	s.writeLock.Lock()
	defer s.writeLock.Unlock()
	next := *s.snapshot.Load()
	s.setRV(&next, rv, rvInt, parseErr)
	s.snapshot.Store(&next)
}

func (s *locklessStore) LastStoreSyncResourceVersion() string {
	if !clientgofeaturegate.FeatureGates().Enabled(clientgofeaturegate.AtomicFIFO) {
		return ""
	}
	return s.snapshot.Load().rv
}

func (s *locklessStore) Get(key string) (item interface{}, exists bool) {
	found, exists := s.snapshot.Load().items.Get(locklessItem{key: key})
	return found.obj, exists
}

func (s *locklessStore) List() []interface{} {
	items := s.snapshot.Load().items
	list := make([]interface{}, 0, items.Len())
	items.Ascend(func(item locklessItem) bool {
		list = append(list, item.obj)
		return true
	})
	return list
}

func (s *locklessStore) ListKeys() []string {
	items := s.snapshot.Load().items
	list := make([]string, 0, items.Len())
	items.Ascend(func(item locklessItem) bool {
		list = append(list, item.key)
		return true
	})
	return list
}

// ascendLocklessIndexValue calls fn for every entry of the given index value in key order.
func ascendLocklessIndexValue(index *btree.BTree[locklessIndexEntry], value string, fn func(locklessIndexEntry)) {
	index.AscendGreaterOrEqual(locklessIndexEntry{value: value}, func(entry locklessIndexEntry) bool {
		if entry.value != value {
			return false
		}
		fn(entry)
		return true
	})
}

// countLocklessIndexValue lets readers size their result, a second scan is cheaper than growing it.
func countLocklessIndexValue(index *btree.BTree[locklessIndexEntry], value string) int {
	count := 0
	ascendLocklessIndexValue(index, value, func(locklessIndexEntry) { count++ })
	return count
}

func (s *locklessStore) Index(indexName string, obj interface{}) ([]interface{}, error) {
	snap := s.snapshot.Load()
	indexFunc := snap.indexers[indexName]
	if indexFunc == nil {
		return nil, fmt.Errorf("Index with name %s does not exist", indexName)
	}
	values, err := indexFunc(obj)
	if err != nil {
		return nil, err
	}
	index := snap.indexes[indexName]
	if len(values) == 1 {
		list := make([]interface{}, 0, countLocklessIndexValue(index, values[0]))
		ascendLocklessIndexValue(index, values[0], func(entry locklessIndexEntry) {
			list = append(list, entry.obj)
		})
		return list, nil
	}
	// An object can match several of the values.
	list := []interface{}{}
	seen := sets.Set[string]{}
	for _, value := range values {
		ascendLocklessIndexValue(index, value, func(entry locklessIndexEntry) {
			if !seen.Has(entry.key) {
				seen.Insert(entry.key)
				list = append(list, entry.obj)
			}
		})
	}
	return list, nil
}

func (s *locklessStore) ByIndex(indexName, indexedValue string) ([]interface{}, error) {
	index, ok := s.snapshot.Load().indexes[indexName]
	if !ok {
		return nil, fmt.Errorf("Index with name %s does not exist", indexName)
	}
	list := make([]interface{}, 0, countLocklessIndexValue(index, indexedValue))
	ascendLocklessIndexValue(index, indexedValue, func(entry locklessIndexEntry) {
		list = append(list, entry.obj)
	})
	return list, nil
}

func (s *locklessStore) IndexKeys(indexName, indexedValue string) ([]string, error) {
	index, ok := s.snapshot.Load().indexes[indexName]
	if !ok {
		return nil, fmt.Errorf("Index with name %s does not exist", indexName)
	}
	keys := make([]string, 0, countLocklessIndexValue(index, indexedValue))
	ascendLocklessIndexValue(index, indexedValue, func(entry locklessIndexEntry) {
		keys = append(keys, entry.key)
	})
	return keys, nil
}

func (s *locklessStore) ListIndexFuncValues(indexName string) []string {
	values := []string{}
	index, ok := s.snapshot.Load().indexes[indexName]
	if !ok {
		return values
	}
	pivot := locklessIndexEntry{}
	for seek := true; seek; {
		seek = false
		run := 0
		index.AscendGreaterOrEqual(pivot, func(entry locklessIndexEntry) bool {
			if n := len(values); n == 0 || values[n-1] != entry.value {
				values = append(values, entry.value)
				run = 0
				return true
			}
			run++
			if run <= locklessIndexValueSeekThreshold {
				return true
			}
			// value+"\x00" is the smallest string sorting after value.
			pivot = locklessIndexEntry{value: entry.value + "\x00"}
			seek = true
			return false
		})
	}
	return values
}

// GetIndexers returns a map shared with readers that must not be modified.
func (s *locklessStore) GetIndexers() Indexers {
	return s.snapshot.Load().indexers
}

func (s *locklessStore) AddIndexers(newIndexers Indexers) error {
	s.writeLock.Lock()
	defer s.writeLock.Unlock()

	cur := s.snapshot.Load()
	oldKeys := sets.KeySet(cur.indexers)
	newKeys := sets.KeySet(newIndexers)
	if oldKeys.HasAny(sets.List(newKeys)...) {
		return fmt.Errorf("indexer conflict: %v", oldKeys.Intersection(newKeys))
	}

	next := *cur
	next.indexers = maps.Clone(cur.indexers)
	next.indexes = maps.Clone(cur.indexes)
	for name, indexFunc := range newIndexers {
		index := btree.New(s.degree, locklessIndexEntryLess)
		cur.items.Ascend(func(item locklessItem) bool {
			updateLocklessIndex(name, indexFunc, index, nil, item.obj, item.key)
			return true
		})
		next.indexers[name] = indexFunc
		next.indexes[name] = index
	}
	s.snapshot.Store(&next)
	return nil
}

func (s *locklessStore) Resync() error {
	return nil
}
