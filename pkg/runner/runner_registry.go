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
	"slices"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/versions"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog/v2"
)

// registry keeps the runner's Runner object, as a kubelet keeps its Node: it
// reports the runner's capacity and renews its heartbeat, so a controller assigns
// chunks to it and notices when it is gone.
type registry struct {
	name              string
	client            versioned.Interface
	heartbeatDuration time.Duration
	capacity          map[string]int64
	// meter, if set, gives the throughput and hosts each heartbeat reports.
	meter      *meter
	throughput v1alpha1.RunnerThroughput
	hosts      []v1alpha1.RunnerHostStatus

	// current is the last Runner object read or written; nil until registered.
	current *v1alpha1.Runner
	started bool
	stop    chan struct{}
	done    chan struct{}
}

func newRegistry(name string, client versioned.Interface, heartbeatDuration time.Duration, concurrency, lightConcurrency int) *registry {
	capacity := map[string]int64{v1alpha1.RunnerCapacityChunks: int64(concurrency)}
	if lightConcurrency > 0 {
		capacity[v1alpha1.RunnerCapacityLightChunks] = int64(lightConcurrency)
	}
	return &registry{
		name:              name,
		client:            client,
		heartbeatDuration: heartbeatDuration,
		capacity:          capacity,
		stop:              make(chan struct{}),
		done:              make(chan struct{}),
	}
}

func (g *registry) start(ctx context.Context) {
	g.started = true
	g.beat(ctx)
	go func() {
		defer close(g.done)
		ticker := time.NewTicker(g.heartbeatDuration)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				g.beat(ctx)
			case <-g.stop:
				return
			case <-ctx.Done():
				return
			}
		}
	}()
}

// beat registers the runner if needed and renews its heartbeat.
func (g *registry) beat(ctx context.Context) {
	g.sample()
	err := g.heartbeat(ctx, v1alpha1.RunnerPhaseReady)
	if apierrors.IsConflict(err) {
		// Someone else, like an administrator cordoning the runner, updated it; read it again.
		err = g.heartbeat(ctx, v1alpha1.RunnerPhaseReady)
	}
	if err != nil {
		klog.Warningf("Failed to report runner %s: %v", g.name, err)
	}
}

// sample takes the throughput and hosts the next heartbeat reports.
func (g *registry) sample() {
	if g.meter != nil {
		g.throughput, g.hosts = g.meter.sample()
	}
}

func (g *registry) heartbeat(ctx context.Context, phase v1alpha1.RunnerPhase) error {
	runners := g.client.TaskV1alpha1().Runners()
	current := g.current
	if current == nil {
		got, err := runners.Get(ctx, g.name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			// Created with its status, so the Runner never shows without a heartbeat.
			created := &v1alpha1.Runner{ObjectMeta: metav1.ObjectMeta{Name: g.name}}
			g.report(created, phase)
			got, err = runners.Create(ctx, created, metav1.CreateOptions{})
			if err == nil {
				g.current = got
				return nil
			}
		}
		if err != nil {
			return err
		}
		current = got
	}

	update := current.DeepCopy()
	g.report(update, phase)
	got, err := runners.UpdateStatus(ctx, update, metav1.UpdateOptions{})
	if err != nil {
		g.forget(err)
		return err
	}
	g.current = got
	return nil
}

// report fills in the status a heartbeat reports.
func (g *registry) report(runner *v1alpha1.Runner, phase v1alpha1.RunnerPhase) {
	runner.Status.Phase = phase
	runner.Status.Version = versions.DefaultUserAgent()
	runner.Status.Capacity = g.capacity
	runner.Status.HeartbeatTime = metav1.Now()
	runner.Status.Throughput = g.throughput
	runner.Status.Hosts = g.hosts
	runner.Status.Conditions = slices.DeleteFunc(runner.Status.Conditions, func(c v1alpha1.Condition) bool {
		return c.Type == v1alpha1.RunnerConditionNotResponding
	})
}

// forget drops the cached object after a conflict or deletion, so the next beat reads it again.
func (g *registry) forget(err error) {
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		g.current = nil
	}
}

// shutdown marks the runner as draining, so no more chunks are assigned to it,
// then stops the heartbeat. remove deletes the Runner object once its chunks are released.
func (g *registry) shutdown(ctx context.Context) {
	if !g.started {
		return
	}
	close(g.stop)
	<-g.done
	for i := 0; i < 3; i++ {
		err := g.heartbeat(ctx, v1alpha1.RunnerPhaseDraining)
		if err == nil || !apierrors.IsConflict(err) {
			break
		}
	}
}

func (g *registry) remove(ctx context.Context) {
	err := g.client.TaskV1alpha1().Runners().Delete(ctx, g.name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		klog.Warningf("Failed to delete runner %s: %v", g.name, err)
	}
}
