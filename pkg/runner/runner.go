/*
Copyright 2025 The OpenCIDN Authors.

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

package runner

import (
	"context"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
)

// Runner executes Chunk tasks and reports itself as a Runner object
type Runner struct {
	chunk    *ChunkRunner
	registry *registry

	sharedInformerFactory externalversions.SharedInformerFactory
}

// NewRunner creates a new Runner instance. bandwidth is the bytes per second the
// runner can download, reported as capacity; 0 leaves it unknown. closeConnections,
// if set, drops the client's connections, after a heartbeat got no answer.
func NewRunner(handlerName string, client versioned.Interface, updateDuration, heartbeatDuration time.Duration, concurrency, lightConcurrency int, bandwidth int64, closeConnections func()) *Runner {
	sharedInformerFactory := externalversions.NewSharedInformerFactory(client, 0)
	chunk := NewChunkRunner(handlerName, client, sharedInformerFactory, updateDuration, concurrency, lightConcurrency)
	registry := newRegistry(handlerName, client, heartbeatDuration, concurrency, lightConcurrency)
	registry.meter = chunk.meter
	registry.closeConnections = closeConnections
	if bandwidth > 0 {
		registry.capacity[v1alpha1.RunnerCapacityBandwidth] = bandwidth
	}
	return &Runner{
		chunk:                 chunk,
		registry:              registry,
		sharedInformerFactory: sharedInformerFactory,
	}
}

// Shutdown stops the runner
func (r *Runner) Shutdown(ctx context.Context) error {
	r.registry.shutdown(ctx)

	err := r.chunk.Release(ctx)
	if err != nil {
		return err
	}

	r.registry.remove(ctx)
	return nil
}

// Start starts the runner
func (r *Runner) Start(ctx context.Context) error {
	// Report the runner first, so a controller can assign chunks to it.
	r.registry.start(ctx)

	err := r.chunk.Start(ctx)
	if err != nil {
		return err
	}

	r.sharedInformerFactory.Start(make(<-chan struct{}))
	return nil
}
