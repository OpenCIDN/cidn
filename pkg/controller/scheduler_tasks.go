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
	"sync"
)

// taskQueue runs the writes a scheduling pass decides on besides assignments,
// such as taking back a chunk or marking a runner Unknown, one at a time and off
// the pass, so a slow apiserver does not hold up scheduling. A task is keyed by
// what it acts on: one already waiting or running under its key is not queued
// again, and the next pass queues it anew if it is still needed. Each task reads
// what it acts on from the cache or writes with a resourceVersion, so it acts on
// the latest state, not on the one the pass saw.
type taskQueue struct {
	mu      sync.Mutex
	order   []string
	tasks   map[string]func(context.Context)
	running map[string]struct{}
	signal  chan struct{}
}

func newTaskQueue() *taskQueue {
	return &taskQueue{
		tasks:   map[string]func(context.Context){},
		running: map[string]struct{}{},
		signal:  make(chan struct{}, 1),
	}
}

// add queues the task under the key, unless one is waiting or running under it.
func (q *taskQueue) add(key string, task func(context.Context)) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.tasks[key]; ok {
		return
	}
	if _, ok := q.running[key]; ok {
		return
	}
	q.tasks[key] = task
	q.order = append(q.order, key)
	select {
	case q.signal <- struct{}{}:
	default:
	}
}

// runNext runs the oldest task waiting, and reports whether there was one.
func (q *taskQueue) runNext(ctx context.Context) bool {
	q.mu.Lock()
	if len(q.order) == 0 {
		q.mu.Unlock()
		return false
	}
	key := q.order[0]
	q.order = q.order[1:]
	task := q.tasks[key]
	delete(q.tasks, key)
	q.running[key] = struct{}{}
	q.mu.Unlock()

	task(ctx)

	q.mu.Lock()
	delete(q.running, key)
	q.mu.Unlock()
	return true
}

// drain runs the tasks waiting until there are none, or ctx ends: a task run
// with a context that ended would only fail, and be lost to the drain that
// Shutdown runs with a live one.
func (q *taskQueue) drain(ctx context.Context) {
	for ctx.Err() == nil && q.runNext(ctx) {
	}
}

// run runs tasks as they come, until ctx ends.
func (q *taskQueue) run(ctx context.Context) {
	for {
		q.drain(ctx)
		select {
		case <-q.signal:
		case <-ctx.Done():
			return
		}
	}
}
