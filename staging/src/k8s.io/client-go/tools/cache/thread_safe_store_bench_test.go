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
	"os"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	benchStoreObjectsPerNamespace = 100
	benchStoreObjectsPerNode      = 100
	benchStoreNodeIndex           = "node"
)

type benchStoreImpl struct {
	name string
	new  func(Indexers) ThreadSafeStore
}

// benchStoreImpls honors BENCH_STORE_DEGREES, a comma separated list of btree degrees
// to benchmark instead of the default one.
func benchStoreImpls() []benchStoreImpl {
	impls := []benchStoreImpl{{"impl=map", func(indexers Indexers) ThreadSafeStore {
		return newTestThreadSafeMap(indexers, Indices{})
	}}}
	degrees := os.Getenv("BENCH_STORE_DEGREES")
	if degrees == "" {
		return append(impls, benchStoreImpl{"impl=lockless", func(indexers Indexers) ThreadSafeStore {
			return newTestLocklessStore(indexers)
		}})
	}
	for _, value := range strings.Split(degrees, ",") {
		degree, err := strconv.Atoi(value)
		if err != nil {
			panic(err)
		}
		impls = append(impls, benchStoreImpl{fmt.Sprintf("impl=lockless-degree%d", degree), func(indexers Indexers) ThreadSafeStore {
			return newLocklessStore(indexers, newTestStoreMetrics(), degree)
		}})
	}
	return impls
}

// benchStoreSizes honors BENCH_STORE_SIZES, a comma separated list of object counts.
func benchStoreSizes() []int {
	sizes := os.Getenv("BENCH_STORE_SIZES")
	if sizes == "" {
		return []int{1_000, 10_000, 100_000, 1_000_000}
	}
	var out []int
	for _, value := range strings.Split(sizes, ",") {
		size, err := strconv.Atoi(value)
		if err != nil {
			panic(err)
		}
		out = append(out, size)
	}
	return out
}

func benchStoreIndexers() Indexers {
	return Indexers{
		NamespaceIndex: MetaNamespaceIndexFunc,
		benchStoreNodeIndex: func(obj interface{}) ([]string, error) {
			return []string{obj.(*metav1.PartialObjectMetadata).Labels[benchStoreNodeIndex]}, nil
		},
	}
}

// benchStoreFixture is the content of an informer of pods spread over namespaces and nodes.
type benchStoreFixture struct {
	keys       []string
	namespaces []string
	objs       []interface{}
	// moved are the same objects on another node.
	moved []interface{}
	// order is a random permutation of the object positions.
	order []int
}

var benchStoreFixtures = map[int]*benchStoreFixture{}

func benchStoreFixtureFor(size int) *benchStoreFixture {
	if f, ok := benchStoreFixtures[size]; ok {
		return f
	}
	f := &benchStoreFixture{
		keys:  make([]string, size),
		objs:  make([]interface{}, size),
		moved: make([]interface{}, size),
		order: rand.New(rand.NewSource(1)).Perm(size),
	}
	nodes := max(1, size/benchStoreObjectsPerNode)
	nodeNames := make([]string, nodes)
	for i := range nodeNames {
		nodeNames[i] = fmt.Sprintf("node-%d", i)
	}
	for i := 0; i < size; i++ {
		if i%benchStoreObjectsPerNamespace == 0 {
			f.namespaces = append(f.namespaces, fmt.Sprintf("namespace-%d", i/benchStoreObjectsPerNamespace))
		}
		namespace := f.namespaces[len(f.namespaces)-1]
		name := fmt.Sprintf("deployment-%d-5d4f8c7b9-%05d", i%17, i)
		newObj := func(node string) interface{} {
			return &metav1.PartialObjectMetadata{ObjectMeta: metav1.ObjectMeta{
				Namespace:       namespace,
				Name:            name,
				ResourceVersion: strconv.Itoa(i + 1),
				Labels:          map[string]string{benchStoreNodeIndex: node},
			}}
		}
		f.keys[i] = namespace + "/" + name
		// The node is unrelated to the namespace, like for scheduled pods.
		f.objs[i] = newObj(nodeNames[f.order[i]%nodes])
		f.moved[i] = newObj(nodeNames[(f.order[i]+1)%nodes])
	}
	benchStoreFixtures[size] = f
	return f
}

func (f *benchStoreFixture) items() map[string]interface{} {
	items := make(map[string]interface{}, len(f.keys))
	for i, key := range f.keys {
		items[key] = f.objs[i]
	}
	return items
}

// BenchmarkThreadSafeStore measures uncontended operations. Run with for example
// -bench=ThreadSafeStore$ -benchmem and compare with benchstat -col /impl.
func BenchmarkThreadSafeStore(b *testing.B) {
	for _, size := range benchStoreSizes() {
		f := benchStoreFixtureFor(size)
		for _, impl := range benchStoreImpls() {
			store := impl.new(benchStoreIndexers())
			store.Replace(f.items(), "1")
			run := func(op string, fn func(b *testing.B)) {
				b.Run(fmt.Sprintf("op=%s/size=%d/%s", op, size, impl.name), func(b *testing.B) {
					b.ReportAllocs()
					fn(b)
				})
			}

			run("Get", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					if _, ok := store.Get(f.keys[f.order[i%size]]); !ok {
						b.Fatal("missing key")
					}
				}
			})
			run("GetParallel", func(b *testing.B) {
				var offset atomic.Int64
				b.RunParallel(func(pb *testing.PB) {
					i := int(offset.Add(7919))
					for pb.Next() {
						i++
						if _, ok := store.Get(f.keys[f.order[i%size]]); !ok {
							b.Fatal("missing key")
						}
					}
				})
			})
			run("List", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					if len(store.List()) != size {
						b.Fatal("unexpected length")
					}
				}
			})
			run("ByIndex", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					objs, err := store.ByIndex(NamespaceIndex, f.namespaces[i%len(f.namespaces)])
					if err != nil || len(objs) == 0 {
						b.Fatal("unexpected result")
					}
				}
			})
			run("ByIndexParallel", func(b *testing.B) {
				var offset atomic.Int64
				b.RunParallel(func(pb *testing.PB) {
					i := int(offset.Add(7919))
					for pb.Next() {
						i++
						objs, err := store.ByIndex(NamespaceIndex, f.namespaces[i%len(f.namespaces)])
						if err != nil || len(objs) == 0 {
							b.Fatal("unexpected result")
						}
					}
				})
			})
			run("IndexKeys", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					keys, err := store.IndexKeys(NamespaceIndex, f.namespaces[i%len(f.namespaces)])
					if err != nil || len(keys) == 0 {
						b.Fatal("unexpected result")
					}
				}
			})
			// Update replaces an object without changing its index values, like a status update.
			run("Update", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					at := f.order[i%size]
					store.Update(f.keys[at], f.objs[at])
				}
			})
			// UpdateReindex moves an object between two values of one index.
			run("UpdateReindex", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					at := f.order[i%size]
					if (i/size)%2 == 0 {
						store.Update(f.keys[at], f.moved[at])
					} else {
						store.Update(f.keys[at], f.objs[at])
					}
				}
				b.StopTimer()
				for i, key := range f.keys {
					store.Update(key, f.objs[i])
				}
			})
			run("DeleteAdd", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					at := f.order[i%size]
					store.Delete(f.keys[at])
					store.Add(f.keys[at], f.objs[at])
				}
			})
			// Transaction applies 100 updates at once, like a batch popped from the FIFO.
			run("Transaction100", func(b *testing.B) {
				txns := make([]ThreadSafeStoreTransaction, 100)
				txnStore := store.(ThreadSafeStoreWithTransaction)
				for i := 0; i < b.N; i++ {
					for j := range txns {
						at := f.order[(i*len(txns)+j)%size]
						txns[j] = ThreadSafeStoreTransaction{Transaction{Type: TransactionTypeUpdate, Object: f.objs[at]}, f.keys[at]}
					}
					txnStore.Transaction(txns...)
				}
			})
			run("Replace", func(b *testing.B) {
				for i := 0; i < b.N; i++ {
					b.StopTimer()
					items := f.items()
					b.StartTimer()
					store.Replace(items, "1")
				}
			})
		}
	}
}

// BenchmarkThreadSafeStoreContended measures the latency of a writer while readers
// keep reading, and reports how many reads completed meanwhile.
func BenchmarkThreadSafeStoreContended(b *testing.B) {
	reads := map[string]func(store ThreadSafeStore, f *benchStoreFixture, i int){
		"ByIndex": func(store ThreadSafeStore, f *benchStoreFixture, i int) {
			_, _ = store.ByIndex(NamespaceIndex, f.namespaces[i%len(f.namespaces)])
		},
		"List": func(store ThreadSafeStore, f *benchStoreFixture, i int) {
			_ = store.List()
		},
	}
	for _, size := range benchStoreSizes() {
		f := benchStoreFixtureFor(size)
		for _, impl := range benchStoreImpls() {
			store := impl.new(benchStoreIndexers())
			store.Replace(f.items(), "1")
			for _, read := range []string{"ByIndex", "List"} {
				for _, readers := range []int{1, 8} {
					b.Run(fmt.Sprintf("read=%s/readers=%d/size=%d/%s", read, readers, size, impl.name), func(b *testing.B) {
						var stop atomic.Bool
						var completed atomic.Int64
						var wg sync.WaitGroup
						for r := 0; r < readers; r++ {
							wg.Add(1)
							go func() {
								defer wg.Done()
								i := r * 7919
								for !stop.Load() {
									reads[read](store, f, i)
									i++
								}
								completed.Add(int64(i - r*7919))
							}()
						}
						b.ReportAllocs()
						b.ResetTimer()
						for i := 0; i < b.N; i++ {
							at := f.order[i%size]
							store.Update(f.keys[at], f.objs[at])
						}
						b.StopTimer()
						stop.Store(true)
						wg.Wait()
						b.ReportMetric(float64(completed.Load())/b.Elapsed().Seconds(), "reads/s")
					})
				}
			}
		}
	}
}

// BenchmarkThreadSafeStoreMemory reports the heap retained by a store, excluding the
// objects and their keys. Run with -benchtime=1x.
func BenchmarkThreadSafeStoreMemory(b *testing.B) {
	heap := func() uint64 {
		runtime.GC()
		runtime.GC()
		var stats runtime.MemStats
		runtime.ReadMemStats(&stats)
		return stats.HeapAlloc
	}
	loads := map[string]func(store ThreadSafeStore, f *benchStoreFixture){
		"Replace": func(store ThreadSafeStore, f *benchStoreFixture) {
			store.Replace(f.items(), "1")
		},
		// Adds in key order leave the btree nodes as empty as they can be.
		"SortedAdds": func(store ThreadSafeStore, f *benchStoreFixture) {
			for i, key := range f.keys {
				store.Add(key, f.objs[i])
			}
		},
		"RandomAdds": func(store ThreadSafeStore, f *benchStoreFixture) {
			for _, at := range f.order {
				store.Add(f.keys[at], f.objs[at])
			}
		},
	}
	for _, size := range benchStoreSizes() {
		f := benchStoreFixtureFor(size)
		for _, impl := range benchStoreImpls() {
			for _, load := range []string{"Replace", "SortedAdds", "RandomAdds"} {
				for _, indexed := range []bool{false, true} {
					b.Run(fmt.Sprintf("load=%s/indexed=%v/size=%d/%s", load, indexed, size, impl.name), func(b *testing.B) {
						var retained uint64
						for i := 0; i < b.N; i++ {
							before := heap()
							indexers := Indexers{}
							if indexed {
								indexers = benchStoreIndexers()
							}
							store := impl.new(indexers)
							loads[load](store, f)
							retained = heap() - before
							runtime.KeepAlive(store)
						}
						b.ReportMetric(float64(retained)/float64(size), "retained-B/obj")
						b.ReportMetric(float64(retained)/(1<<20), "retained-MiB")
						b.ReportMetric(0, "ns/op")
					})
				}
			}
		}
	}
}
