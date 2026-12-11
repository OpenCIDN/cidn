/*
Copyright 2026 The OpenCIDN Authors.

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

package controller

import (
	"context"
	"fmt"
	"io"
	"os"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

// schedulerBenchCase is the state of the runners a benchmarked pass finds.
type schedulerBenchCase struct {
	name string
	// light is the light slots of each runner; 0 shares them with the others.
	light int64
	// freeHeavy is the slots for chunks with a destination free in all.
	freeHeavy int
	// bearer has every pending chunk wait for a bearer with no token.
	bearer bool
}

const (
	benchRunners   = 20
	benchPerRunner = 10
)

// newBenchScheduler returns a scheduler with n chunks pending over three
// priorities and fifty source hosts, and benchRunners runners whose slots for
// chunks with a destination are all taken but bc.freeHeavy.
func newBenchScheduler(b *testing.B, n int, bc schedulerBenchCase) *ChunkSchedulerController {
	b.Helper()
	client := fake.NewSimpleClientset()
	factory := externalversions.NewSharedInformerFactory(client, 0)
	c := NewChunkSchedulerController(testHandlerName, client, factory)
	c.now = func() time.Time { return schedulerTestNow }
	informers := factory.Task().V1alpha1()
	add := func(indexer cache.Indexer, obj any) {
		if err := indexer.Add(obj); err != nil {
			b.Fatal(err)
		}
	}

	free := bc.freeHeavy
	for r := 0; r < benchRunners; r++ {
		name := fmt.Sprintf("r%02d", r)
		add(informers.Runners().Informer().GetIndexer(), newTestRunnerObject(name, benchPerRunner, bc.light, time.Second))
		for i := 0; i < benchPerRunner; i++ {
			if free > 0 {
				free--
				continue
			}
			running := withHandler(newTestPendingChunk(fmt.Sprintf("run-%s-%d", name, i), 0, false), name, v1alpha1.ChunkPhaseRunning)
			add(informers.Chunks().Informer().GetIndexer(), running)
		}
	}
	if bc.bearer {
		add(informers.Bearers().Informer().GetIndexer(), &v1alpha1.Bearer{ObjectMeta: metav1.ObjectMeta{Name: "bearer"}})
	}
	// Only a pass that assigns writes: the apiserver needs the chunks for that alone.
	assigns := bc.freeHeavy > 0 && !bc.bearer
	for i := 0; i < n; i++ {
		chunk := newTestPendingChunk(fmt.Sprintf("pending-%06d", i), int64(i%3), false)
		chunk.CreationTimestamp = metav1.NewTime(schedulerTestNow.Add(-time.Duration(i%600) * time.Second))
		chunk.Spec.Source.Request.URL = fmt.Sprintf("http://source-%d.example/blob", i%50)
		if bc.bearer {
			chunk.Spec.BearerName = "bearer"
		}
		add(informers.Chunks().Informer().GetIndexer(), chunk)
		if assigns {
			if _, err := client.TaskV1alpha1().Chunks().Create(context.Background(), chunk, metav1.CreateOptions{}); err != nil {
				b.Fatal(err)
			}
		}
	}
	return c
}

// BenchmarkSchedulerPass times a scheduling pass over long queues. The cache is
// left as it is between passes, and what a pass assumed is forgotten, so every
// pass finds the same queue and the same free slots.
func BenchmarkSchedulerPass(b *testing.B) {
	// The pass logs what it assigns and leaves; writing that out is not what is timed.
	klog.LogToStderr(false)
	klog.SetOutput(io.Discard)
	b.Cleanup(func() {
		klog.SetOutput(os.Stderr)
		klog.LogToStderr(true)
	})

	cases := []schedulerBenchCase{
		{name: "full_sharedLight", light: 0},
		{name: "heavyFull_lightFree", light: 8},
		{name: "oneHeavyFree", light: 8, freeHeavy: 1},
		{name: "oneHeavyFree_allWaitBearer", light: 8, freeHeavy: 1, bearer: true},
	}
	for _, n := range []int{2000, 20000, 100000} {
		for _, bc := range cases {
			b.Run(fmt.Sprintf("N=%d/%s", n, bc.name), func(b *testing.B) {
				c := newBenchScheduler(b, n, bc)
				ctx := context.Background()
				b.ReportAllocs()
				b.ResetTimer()
				for i := 0; i < b.N; i++ {
					c.reconcile(ctx)
					b.StopTimer()
					c.writes.Wait()
					c.assumedMu.Lock()
					clear(c.assumed)
					c.assumedMu.Unlock()
					b.StartTimer()
				}
			})
		}
	}
}
