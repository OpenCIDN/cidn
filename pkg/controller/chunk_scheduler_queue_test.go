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
	"fmt"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
)

// A pass with only light slots free leaves the chunks with a destination out of
// its queue, and one whose heavy slots fill up goes on with the light chunks:
// either way the light chunks queued behind many heavy ones get their slots.
func TestSchedulerAssignsLightChunksQueuedBehindHeavyOnes(t *testing.T) {
	for _, tc := range []struct {
		name      string
		freeHeavy bool
		wantHeavy int
	}{
		{name: "heavy slots full", freeHeavy: false, wantHeavy: 0},
		{name: "heavy slot filled in the pass", freeHeavy: true, wantHeavy: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			objects := []runtime.Object{newTestRunnerObject("r1", 1, 2, 0)}
			if !tc.freeHeavy {
				objects = append(objects, withHandler(newTestPendingChunk("running", 0, false), "r1", v1alpha1.ChunkPhaseRunning))
			}
			for i := 0; i < 100; i++ {
				objects = append(objects, newTestPendingChunk(fmt.Sprintf("heavy-%03d", i), 10, false))
			}
			for i := 0; i < 3; i++ {
				objects = append(objects, newTestPendingChunk(fmt.Sprintf("light-%d", i), int64(3-i), true))
			}
			c, client := newTestScheduler(t, objects...)
			syncReconcile(c)

			for name, want := range map[string]string{"light-0": "r1", "light-1": "r1", "light-2": ""} {
				if got := getChunk(t, client, name).Status.HandlerName; got != want {
					t.Errorf("%s: handler %q, want %q", name, got, want)
				}
			}
			heavy := 0
			for i := 0; i < 100; i++ {
				if getChunk(t, client, fmt.Sprintf("heavy-%03d", i)).Status.HandlerName != "" {
					heavy++
				}
			}
			if heavy != tc.wantHeavy {
				t.Errorf("assigned %d chunks with a destination, want %d", heavy, tc.wantHeavy)
			}
		})
	}
}

// The pass may hand out the last chunk with a destination in its queue before
// the chunk that continues it: that one is taken right after it all the same,
// though the queue has nothing of its kind left by then.
func TestSchedulerTakesAPartWhosePredecessorIsTheLastInThePass(t *testing.T) {
	p2 := part("p2", "p1", 2*time.Minute)
	p2.Spec.Priority = 1
	c, client := newTestScheduler(t,
		newTestRunnerObject("r1", 2, 8, 0),
		p2,
		part("p1", "-", time.Minute),
	)
	syncReconcile(c)
	for _, name := range []string{"p1", "p2"} {
		if got := getChunk(t, client, name).Status.HandlerName; got != "r1" {
			t.Errorf("%s: handler %q, want assigned in the same pass", name, got)
		}
	}
	if c.left.any() {
		t.Errorf("left %v, want nothing", c.left)
	}
}

// The chunks waiting longest keep their share of the light slots while the
// other slots are full, however long the chunks with a destination behind them
// have waited.
func TestSchedulerKeepsTheStarvationShareOfLightSlots(t *testing.T) {
	objects := []runtime.Object{
		newTestRunnerObject("r1", 1, 4, 0),
		withHandler(newTestPendingChunk("running", 0, false), "r1", v1alpha1.ChunkPhaseRunning),
	}
	for i := 0; i < 10; i++ {
		objects = append(objects, overdueChunk(fmt.Sprintf("heavy-%d", i), 0, starvationAge+time.Hour))
		objects = append(objects, newTestPendingChunk(fmt.Sprintf("high-%d", i), 10, true))
	}
	for i := 0; i < 3; i++ {
		low := newTestPendingChunk(fmt.Sprintf("low-%d", i), 0, true)
		low.CreationTimestamp = metav1.NewTime(schedulerTestNow.Add(-starvationAge - time.Duration(i+1)*time.Minute))
		objects = append(objects, low)
	}
	c, client := newTestScheduler(t, objects...)
	syncReconcile(c)

	var high, low int
	for i := 0; i < 10; i++ {
		if getChunk(t, client, fmt.Sprintf("high-%d", i)).Status.HandlerName != "" {
			high++
		}
		if getChunk(t, client, fmt.Sprintf("heavy-%d", i)).Status.HandlerName != "" {
			t.Errorf("heavy-%d assigned with every slot for it taken", i)
		}
	}
	for i := 0; i < 3; i++ {
		if getChunk(t, client, fmt.Sprintf("low-%d", i)).Status.HandlerName != "" {
			low++
		}
	}
	if high != 3 || low != 1 {
		t.Errorf("assigned %d high and %d low, want 3 and 1", high, low)
	}
	if got := getChunk(t, client, "low-2").Status.HandlerName; got != "r1" {
		t.Error("the light chunk waiting longest not assigned")
	}
}
