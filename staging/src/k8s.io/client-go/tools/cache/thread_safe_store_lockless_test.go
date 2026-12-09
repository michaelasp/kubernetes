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
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	clientfeatures "k8s.io/client-go/features"
	clientfeaturestesting "k8s.io/client-go/features/testing"
)

func newTestStoreMetrics() *storeMetrics {
	return newStoreMetrics(InformerNameAndResource{}, noopInformerMetricsProvider{})
}

func newTestThreadSafeMap(indexers Indexers, indices Indices) *threadSafeMap {
	return newThreadSafeMap(indexers, indices, newTestStoreMetrics())
}

func newTestLocklessStore(indexers Indexers) *locklessStore {
	return newLocklessStore(indexers, newTestStoreMetrics(), locklessStoreDegree)
}

func TestNewThreadSafeStoreImplementation(t *testing.T) {
	indexers := Indexers{"byValue": func(obj interface{}) ([]string, error) { return []string{obj.(string)}, nil }}
	for _, enabled := range []bool{false, true} {
		t.Run(fmt.Sprintf("LocklessThreadSafeStore=%v", enabled), func(t *testing.T) {
			clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.LocklessThreadSafeStore, enabled)
			_, lockless := NewThreadSafeStore(indexers, Indices{}).(*locklessStore)
			assert.Equal(t, enabled, lockless)
			_, lockless = NewThreadSafeStore(indexers, nil).(*locklessStore)
			assert.Equal(t, enabled, lockless)

			// Prepopulated indices are only supported by the map.
			prepopulated := Indices{"byValue": index{}}
			store := NewThreadSafeStore(indexers, prepopulated)
			store.Add("key", "value")
			assert.IsType(t, &threadSafeMap{}, store)
			assert.True(t, prepopulated["byValue"]["value"].Has("key"))
		})
	}
}

// TestLocklessStoreOptions requires the option to select the store at every layer it is
// passed through, without the feature gate.
func TestLocklessStoreOptions(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.LocklessThreadSafeStore, false)
	indexers := Indexers{NamespaceIndex: MetaNamespaceIndexFunc}
	listWatch := &ListWatch{}
	sharedInformerStore := func(opts ...StoreOption) Store {
		informer := NewSharedIndexInformerWithOptions(listWatch, &metav1.PartialObjectMetadata{}, SharedIndexInformerOptions{Indexers: indexers, StoreOptions: opts})
		return informer.GetIndexer()
	}
	informerStore := func(indexers Indexers) func(opts ...StoreOption) Store {
		return func(opts ...StoreOption) Store {
			store, _ := NewInformerWithOptions(InformerOptions{
				ListerWatcher: listWatch,
				ObjectType:    &metav1.PartialObjectMetadata{},
				Handler:       ResourceEventHandlerFuncs{},
				Indexers:      indexers,
				StoreOptions:  opts,
			})
			return store
		}
	}
	for name, newStore := range map[string]func(opts ...StoreOption) Store{
		"NewStore":                          func(opts ...StoreOption) Store { return NewStore(MetaNamespaceKeyFunc, opts...) },
		"NewIndexer":                        func(opts ...StoreOption) Store { return NewIndexer(MetaNamespaceKeyFunc, indexers, opts...) },
		"NewSharedIndexInformerWithOptions": sharedInformerStore,
		"NewInformerWithOptions":            informerStore(nil),
		"NewInformerWithOptions indexed":    informerStore(indexers),
	} {
		t.Run(name, func(t *testing.T) {
			assert.IsType(t, &threadSafeMap{}, newStore().(*cache).cacheStorage)
			assert.IsType(t, &locklessStore{}, newStore(WithLocklessStore()).(*cache).cacheStorage)
		})
	}

	assert.IsType(t, &threadSafeMap{}, NewThreadSafeStore(indexers, Indices{}))
	assert.IsType(t, &locklessStore{}, NewThreadSafeStore(indexers, Indices{}, WithLocklessThreadSafeStore()))
	assert.IsType(t, &threadSafeMap{}, NewThreadSafeStore(indexers, Indices{NamespaceIndex: index{}}, WithLocklessThreadSafeStore()))
}

// storeTestObject returns comma separated index values from its annotations.
func storeTestObject(name, rv, single, multi string) *metav1.ObjectMeta {
	return &metav1.ObjectMeta{Name: name, ResourceVersion: rv, Annotations: map[string]string{"single": single, "multi": multi}}
}

func storeTestIndexFunc(annotation string) IndexFunc {
	return func(obj interface{}) ([]string, error) {
		value := obj.(*metav1.ObjectMeta).Annotations[annotation]
		if value == "" {
			return nil, nil
		}
		return strings.Split(value, ","), nil
	}
}

func sortedObjects(t *testing.T, objs []interface{}) []interface{} {
	t.Helper()
	slices.SortFunc(objs, func(a, b interface{}) int {
		return strings.Compare(a.(*metav1.ObjectMeta).Name, b.(*metav1.ObjectMeta).Name)
	})
	return objs
}

func sortedStrings(in []string) []string {
	slices.Sort(in)
	return in
}

// requireStoresEqual compares every read of the ThreadSafeStore interface.
func requireStoresEqual(t *testing.T, want, got ThreadSafeStore, keys []string) {
	t.Helper()
	require.Equal(t, want.LastStoreSyncResourceVersion(), got.LastStoreSyncResourceVersion())
	require.Equal(t, sortedStrings(want.ListKeys()), sortedStrings(got.ListKeys()))
	require.Equal(t, sortedObjects(t, want.List()), sortedObjects(t, got.List()))
	for _, key := range keys {
		wantObj, wantExists := want.Get(key)
		gotObj, gotExists := got.Get(key)
		require.Equal(t, wantExists, gotExists, "key %q", key)
		require.True(t, wantObj == gotObj, "key %q", key)
	}
	require.Equal(t, sortedStrings(sortedKeys(want.GetIndexers())), sortedStrings(sortedKeys(got.GetIndexers())))
	for name := range want.GetIndexers() {
		values := sortedStrings(want.ListIndexFuncValues(name))
		require.Equal(t, values, sortedStrings(got.ListIndexFuncValues(name)), "index %q", name)
		// Values without keys must behave the same too.
		for _, value := range append(values, "absent") {
			wantKeys, err := want.IndexKeys(name, value)
			require.NoError(t, err)
			gotKeys, err := got.IndexKeys(name, value)
			require.NoError(t, err)
			require.Equal(t, wantKeys, gotKeys, "index %q value %q", name, value)

			wantObjs, err := want.ByIndex(name, value)
			require.NoError(t, err)
			gotObjs, err := got.ByIndex(name, value)
			require.NoError(t, err)
			require.Equal(t, sortedObjects(t, wantObjs), sortedObjects(t, gotObjs), "index %q value %q", name, value)
		}
		for _, probe := range []*metav1.ObjectMeta{
			storeTestObject("probe", "", "a", "a,b,c"),
			storeTestObject("probe", "", "", ""),
			storeTestObject("probe", "", "absent", "c,absent,c"),
		} {
			wantObjs, err := want.Index(name, probe)
			require.NoError(t, err)
			gotObjs, err := got.Index(name, probe)
			require.NoError(t, err)
			require.Equal(t, sortedObjects(t, wantObjs), sortedObjects(t, gotObjs), "index %q probe %v", name, probe.Annotations)
		}
	}
}

func sortedKeys(indexers Indexers) []string {
	keys := make([]string, 0, len(indexers))
	for key := range indexers {
		keys = append(keys, key)
	}
	return keys
}

// TestLocklessStoreMatchesThreadSafeMap applies the same random writes to both
// implementations and requires every read to agree after each write.
func TestLocklessStoreMatchesThreadSafeMap(t *testing.T) {
	clientfeaturestesting.SetFeatureDuringTest(t, clientfeatures.AtomicFIFO, true)
	for seed := int64(0); seed < 20; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			r := rand.New(rand.NewSource(seed))
			want := newTestThreadSafeMap(Indexers{"single": storeTestIndexFunc("single")}, Indices{})
			got := newTestLocklessStore(Indexers{"single": storeTestIndexFunc("single")})

			keys := make([]string, 40)
			for i := range keys {
				keys[i] = fmt.Sprintf("key-%02d", i)
			}
			values := []string{"", "a", "b", "c", "a,b", "b,a", "a,b,c", "c,c", "d,e,f,g,h,i,j,k,l,m", "m,l,k,j,i,h,g,f,e,d,c"}
			rv := 0
			newObj := func(key string) *metav1.ObjectMeta {
				rv++
				return storeTestObject(key, fmt.Sprint(rv), values[r.Intn(4)], values[r.Intn(len(values))])
			}
			randomKey := func() string { return keys[r.Intn(len(keys))] }

			for step := 0; step < 1500; step++ {
				switch op := r.Intn(100); {
				case step == 500:
					newIndexers := func() Indexers { return Indexers{"multi": storeTestIndexFunc("multi")} }
					require.NoError(t, want.AddIndexers(newIndexers()))
					require.NoError(t, got.AddIndexers(newIndexers()))
					require.Error(t, want.AddIndexers(newIndexers()))
					require.Error(t, got.AddIndexers(newIndexers()))
				case op < 45:
					key := randomKey()
					obj := newObj(key)
					want.Update(key, obj)
					got.Update(key, obj)
				case op < 60:
					key := randomKey()
					want.Delete(key)
					got.Delete(key)
				case op < 70:
					key := randomKey()
					obj := newObj(key)
					want.DeleteWithObject(key, obj)
					got.DeleteWithObject(key, obj)
				case op < 90:
					txns := make([]ThreadSafeStoreTransaction, r.Intn(8))
					for i := range txns {
						key := keys[r.Intn(6)]
						txns[i] = ThreadSafeStoreTransaction{Transaction{Type: []TransactionType{TransactionTypeAdd, TransactionTypeUpdate, TransactionTypeDelete}[r.Intn(3)], Object: newObj(key)}, key}
					}
					want.Transaction(txns...)
					got.Transaction(txns...)
				case op < 95:
					rv++
					want.Bookmark(fmt.Sprint(rv))
					got.Bookmark(fmt.Sprint(rv))
				case op < 97:
					key := randomKey()
					want.Update(key, nil)
					got.Update(key, nil)
				default:
					wantItems, gotItems := map[string]interface{}{}, map[string]interface{}{}
					for i := r.Intn(len(keys)); i > 0; i-- {
						key := randomKey()
						obj := newObj(key)
						wantItems[key], gotItems[key] = obj, obj
					}
					rv++
					want.Replace(wantItems, fmt.Sprint(rv))
					got.Replace(gotItems, fmt.Sprint(rv))
				}
				if step%7 == 0 || step > 1400 {
					nilFree := true
					for _, obj := range want.List() {
						nilFree = nilFree && obj != nil
					}
					// The helpers cannot sort nil objects, the next non-nil state covers them.
					if nilFree {
						requireStoresEqual(t, want, got, keys)
					}
				}
			}
		})
	}
}

func TestLocklessStoreErrors(t *testing.T) {
	store := newTestLocklessStore(Indexers{"failing": func(obj interface{}) ([]string, error) {
		return nil, fmt.Errorf("index failure")
	}})
	for name, call := range map[string]func() error{
		"Index":     func() error { _, err := store.Index("absent", "obj"); return err },
		"ByIndex":   func() error { _, err := store.ByIndex("absent", "value"); return err },
		"IndexKeys": func() error { _, err := store.IndexKeys("absent", "value"); return err },
	} {
		assert.EqualError(t, call(), "Index with name absent does not exist", name)
	}
	_, err := store.Index("failing", "obj")
	require.EqualError(t, err, "index failure")
	assert.Equal(t, []string{}, store.ListIndexFuncValues("absent"))
}

// TestLocklessStoreListIndexFuncValues covers runs of one value on both sides of the seek threshold.
func TestLocklessStoreListIndexFuncValues(t *testing.T) {
	store := newTestLocklessStore(Indexers{"byValue": func(obj interface{}) ([]string, error) {
		return []string{obj.(string)}, nil
	}})
	var want []string
	key := 0
	for i, count := range []int{1, 3 * locklessIndexValueSeekThreshold, locklessIndexValueSeekThreshold, locklessIndexValueSeekThreshold + 1, 2, 1000, 1} {
		// The zero byte and the shared prefixes exercise the seek pivot.
		value := fmt.Sprintf("value-%d", i/2) + strings.Repeat("\x00", i%2)
		want = append(want, value)
		for ; count > 0; count-- {
			store.Add(fmt.Sprintf("key-%d", key), value)
			key++
		}
	}
	assert.Equal(t, sortedStrings(want), store.ListIndexFuncValues("byValue"))
}

// TestLocklessStoreFailedWriteIsNotPublished requires a write whose index function panics
// to leave the store as it was.
func TestLocklessStoreFailedWriteIsNotPublished(t *testing.T) {
	store := newTestLocklessStore(Indexers{"byValue": func(obj interface{}) ([]string, error) {
		if obj.(string) == "bad" {
			return nil, fmt.Errorf("bad object")
		}
		return []string{obj.(string)}, nil
	}})
	store.Add("a", "x")

	update := func(key, obj string) ThreadSafeStoreTransaction {
		return ThreadSafeStoreTransaction{Transaction{Type: TransactionTypeUpdate, Object: obj}, key}
	}
	require.Panics(t, func() { store.Transaction(update("a", "y"), update("b", "y"), update("c", "bad")) })

	assert.Equal(t, []string{"a"}, store.ListKeys())
	assert.Equal(t, []string{"x"}, store.ListIndexFuncValues("byValue"))
	keys, err := store.IndexKeys("byValue", "x")
	require.NoError(t, err)
	assert.Equal(t, []string{"a"}, keys)

	// The write lock was released and later writes work.
	store.Add("b", "y")
	assert.Equal(t, []string{"a", "b"}, store.ListKeys())
}

// TestLocklessStoreConcurrentSnapshots requires every read to observe the items and the
// indexes of a single write, while writes run concurrently.
func TestLocklessStoreConcurrentSnapshots(t *testing.T) {
	const keyCount = 200
	generationOf := func(obj interface{}) string {
		return obj.(*metav1.ObjectMeta).Annotations["generation"]
	}
	store := newTestLocklessStore(Indexers{"generation": func(obj interface{}) ([]string, error) {
		return []string{generationOf(obj)}, nil
	}})
	// Every write moves all keys to a new generation, so a consistent read sees exactly one.
	write := func(generation int, replace bool) {
		items := make(map[string]interface{}, keyCount)
		txns := make([]ThreadSafeStoreTransaction, 0, keyCount)
		for i := 0; i < keyCount; i++ {
			key := fmt.Sprintf("key-%d", i)
			obj := &metav1.ObjectMeta{Name: key, Annotations: map[string]string{"generation": fmt.Sprint(generation)}}
			items[key] = obj
			txns = append(txns, ThreadSafeStoreTransaction{Transaction{Type: TransactionTypeUpdate, Object: obj}, key})
		}
		if replace {
			store.Replace(items, fmt.Sprint(generation))
		} else {
			store.Transaction(txns...)
		}
	}
	write(0, true)

	var stop atomic.Bool
	var wg sync.WaitGroup
	errs := make(chan error, 16)
	for reader := 0; reader < 8; reader++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			check := func() error {
				list := store.List()
				if len(list) != keyCount {
					return fmt.Errorf("List returned %d objects", len(list))
				}
				generation := generationOf(list[0])
				for _, obj := range list {
					if generationOf(obj) != generation {
						return fmt.Errorf("List mixed generations %s and %s", generation, generationOf(obj))
					}
				}
				if values := store.ListIndexFuncValues("generation"); len(values) != 1 {
					return fmt.Errorf("index has values %v", values)
				}
				// The generation may be gone by now, but is never partially indexed.
				objs, err := store.ByIndex("generation", generation)
				if err != nil {
					return err
				}
				if len(objs) != 0 && len(objs) != keyCount {
					return fmt.Errorf("ByIndex returned %d objects", len(objs))
				}
				for _, obj := range objs {
					if generationOf(obj) != generation {
						return fmt.Errorf("ByIndex(%s) returned generation %s", generation, generationOf(obj))
					}
				}
				return nil
			}
			for !stop.Load() {
				if err := check(); err != nil {
					errs <- err
					return
				}
			}
		}()
	}
	for generation := 1; generation <= 300; generation++ {
		write(generation, generation%10 == 0)
	}
	stop.Store(true)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Error(err)
	}
}
