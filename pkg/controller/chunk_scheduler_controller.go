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

package controller

import (
	"context"
	"fmt"
	"math/rand"
	"sync"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	informers "github.com/OpenCIDN/cidn/pkg/informers/externalversions/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

var (
	// schedulerResync is how often the scheduler runs without any event.
	schedulerResync = 5 * time.Second
	// schedulerMinInterval spaces scheduling passes when events keep coming.
	schedulerMinInterval = 200 * time.Millisecond
	// schedulerShuffleWindow is the window schedule.SortPending shuffles within.
	schedulerShuffleWindow = 32
	// assignTimeout is how long a chunk stays assigned to a runner that does not start it.
	assignTimeout = time.Minute
	// runnerGCAfter is how long after its last heartbeat was seen a Runner object is deleted.
	runnerGCAfter = 2 * time.Hour
	// schedulerAssignConcurrency bounds the assignments written at once.
	schedulerAssignConcurrency = 16
	// bandwidthSaturation is the share of its bandwidth capacity past which a
	// runner gets no more chunks with a destination, whatever its free slots.
	bandwidthSaturation = 0.9
)

// ChunkSchedulerController assigns pending chunks to the runners that report
// themselves, as the scheduler binds pods to the nodes kubelets report: it counts
// a runner's chunks against its capacity and sets status.handlerName, and the
// runner watches only the chunks with its name. Several controller managers may
// assign at once; a resourceVersion conflict decides each chunk. Runners that do
// not report themselves, as older versions, keep claiming pending chunks on their
// own, meeting the scheduler the same way.
type ChunkSchedulerController struct {
	handlerName    string
	client         versioned.Interface
	chunkInformer  informers.ChunkInformer
	bearerInformer informers.BearerInformer
	runnerInformer informers.RunnerInformer
	signal         chan struct{}
	now            func() time.Time

	// assignedAt is when each chunk was first seen assigned and not yet started.
	assignedAt map[string]assignment
	// stats is what the scheduler measured of each runner and host.
	stats *runnerStats
	// heartbeats is when each runner's heartbeat was last seen to change.
	heartbeats map[string]heartbeat
}

// heartbeat is a runner's heartbeat as the scheduler saw it. The scheduler times
// a runner by its own clock from when the heartbeat changed, as the node lifecycle
// controller does with leases, instead of comparing its clock with the runner's:
// status.heartbeatTime is the runner's clock, which may be off.
type heartbeat struct {
	uid   types.UID
	value metav1.Time
	seen  time.Time
}

// observeHeartbeats records the runners' heartbeats that changed since the last
// pass, and forgets the runners that are gone. A runner seen for the first time,
// as after the controller starts or before the runner's first heartbeat, counts
// as just heard from.
func (c *ChunkSchedulerController) observeHeartbeats(runners []*v1alpha1.Runner, now time.Time) {
	names := make(map[string]struct{}, len(runners))
	for _, runner := range runners {
		names[runner.Name] = struct{}{}
		h, ok := c.heartbeats[runner.Name]
		if !ok || h.uid != runner.UID || !h.value.Equal(&runner.Status.HeartbeatTime) {
			c.heartbeats[runner.Name] = heartbeat{uid: runner.UID, value: runner.Status.HeartbeatTime, seen: now}
		}
	}
	for name := range c.heartbeats {
		if _, ok := names[name]; !ok {
			delete(c.heartbeats, name)
		}
	}
}

// sinceHeartbeat is how long ago the runner's heartbeat was last seen to change.
func (c *ChunkSchedulerController) sinceHeartbeat(runner *v1alpha1.Runner, now time.Time) time.Duration {
	h, ok := c.heartbeats[runner.Name]
	if !ok {
		return 0
	}
	return now.Sub(h.seen)
}

type assignment struct {
	runner string
	since  time.Time
}

// NewChunkSchedulerController creates a new ChunkSchedulerController.
func NewChunkSchedulerController(
	handlerName string,
	client versioned.Interface,
	sharedInformerFactory externalversions.SharedInformerFactory,
) *ChunkSchedulerController {
	c := &ChunkSchedulerController{
		handlerName:    handlerName,
		client:         client,
		chunkInformer:  sharedInformerFactory.Task().V1alpha1().Chunks(),
		bearerInformer: sharedInformerFactory.Task().V1alpha1().Bearers(),
		runnerInformer: sharedInformerFactory.Task().V1alpha1().Runners(),
		signal:         make(chan struct{}, 1),
		now:            time.Now,
		assignedAt:     map[string]assignment{},
		heartbeats:     map[string]heartbeat{},
	}
	c.stats = newRunnerStats(c.now())
	addChunkIndexers(c.chunkInformer.Informer())

	handler := cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj interface{}) { c.enqueue() },
		UpdateFunc: func(oldObj, newObj interface{}) { c.enqueue() },
		DeleteFunc: func(obj interface{}) { c.enqueue() },
	}
	c.chunkInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldChunk, _ := oldObj.(*v1alpha1.Chunk)
			if chunk, ok := newObj.(*v1alpha1.Chunk); ok {
				c.stats.observe(oldChunk, chunk, c.now())
			}
			c.enqueue()
		},
		DeleteFunc: func(obj interface{}) { c.enqueue() },
	})
	c.bearerInformer.Informer().AddEventHandler(handler)
	c.runnerInformer.Informer().AddEventHandler(handler)
	return c
}

func (c *ChunkSchedulerController) enqueue() {
	select {
	case c.signal <- struct{}{}:
	default:
	}
}

// Start starts the scheduler.
func (c *ChunkSchedulerController) Start(ctx context.Context) error {
	go c.run(ctx)
	return nil
}

func (c *ChunkSchedulerController) run(ctx context.Context) {
	if !cache.WaitForCacheSync(ctx.Done(),
		c.chunkInformer.Informer().HasSynced,
		c.bearerInformer.Informer().HasSynced,
		c.runnerInformer.Informer().HasSynced,
	) {
		return
	}
	for {
		c.reconcile(ctx)
		select {
		case <-c.signal:
		case <-time.After(schedulerResync):
		case <-ctx.Done():
			return
		}
		select {
		case <-time.After(schedulerMinInterval):
		case <-ctx.Done():
			return
		}
	}
}

// runnerSlots is the free capacity of one runner during a scheduling pass.
type runnerSlots struct {
	name   string
	runner *v1alpha1.Runner
	heavy  int64
	light  int64
	// shared means chunks without a destination take the same slots as the others.
	shared bool
	// saturated means the runner downloads near its bandwidth capacity already.
	saturated bool
	// bandwidth is the runner's bandwidth capacity, 0 if unknown, and ingress
	// its download speed plus what the chunks assigned in this pass should add.
	bandwidth float64
	ingress   float64
	// load is the number of chunks with a destination it holds, by source host.
	load map[string]int
	// reported is the speed one chunk gets from each source host, as the runner reports.
	reported map[string]float64
}

// addLoad counts a chunk with a destination assigned to the runner, expected to
// download at speed, and marks the runner saturated once that fills its bandwidth.
func (s *runnerSlots) addLoad(host string, speed float64) {
	s.load[host]++
	if s.bandwidth > 0 {
		s.ingress += speed
		s.saturated = s.ingress >= bandwidthSaturation*s.bandwidth
	}
}

func (s *runnerSlots) free(light bool) *int64 {
	if light && !s.shared {
		return &s.light
	}
	return &s.heavy
}

func (c *ChunkSchedulerController) reconcile(ctx context.Context) {
	now := c.now()
	runners, err := c.runnerInformer.Lister().List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to list runners: %v", err)
		return
	}

	c.observeHeartbeats(runners, now)

	var slots []*runnerSlots
	running := map[hostKey]int{}
	for _, runner := range runners {
		if c.sinceHeartbeat(runner, now) > schedule.RunnerTimeout {
			c.releaseRunner(ctx, runner, now)
			continue
		}
		s, err := c.runnerSlots(ctx, runner, now, running)
		if err != nil {
			klog.Errorf("failed to count chunks of runner %s: %v", runner.Name, err)
			continue
		}
		if runner.Status.Phase != v1alpha1.RunnerPhaseReady || runner.Spec.Unschedulable {
			continue
		}
		slots = append(slots, s)
	}
	c.forgetAssignments()
	c.stats.tick(now, running)

	if len(slots) == 0 {
		return
	}
	c.assign(ctx, slots, now)
}

// runnerSlots counts the runner's free slots, and takes back the chunks assigned
// to it that it has not started for too long.
// running gets the number of chunks the runner runs against each source host.
func (c *ChunkSchedulerController) runnerSlots(ctx context.Context, runner *v1alpha1.Runner, now time.Time, running map[hostKey]int) (*runnerSlots, error) {
	chunksCap, lightCap, shared := schedule.Capacity(runner)
	s := &runnerSlots{
		name:   runner.Name,
		runner: runner,
		heavy:  chunksCap,
		light:  lightCap,
		shared: shared,
	}
	s.load = map[string]int{}
	s.reported = map[string]float64{}
	if bandwidth := schedule.Bandwidth(runner); bandwidth > 0 {
		s.bandwidth = float64(bandwidth)
		s.ingress = max(float64(runner.Status.Throughput.Ingress), c.stats.ingress(runner.Name))
		s.saturated = s.ingress >= bandwidthSaturation*s.bandwidth
	}
	for _, host := range runner.Status.Hosts {
		if host.ThrottledUntil != nil && host.ThrottledUntil.After(now) {
			c.stats.throttle(runner.Name, host.Host, host.ThrottledUntil.Time, now)
		}
		if host.Direction == v1alpha1.RunnerHostSource && host.Running > 0 && host.Throughput > 0 {
			s.reported[host.Host] = float64(host.Throughput) / float64(host.Running)
		}
	}
	chunks, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkByHandlerIndex, runner.Name)
	if err != nil {
		return nil, err
	}
	for _, chunk := range chunks {
		if chunk.Status.Phase == v1alpha1.ChunkPhasePending {
			a, ok := c.assignedAt[chunk.Name]
			if !ok || a.runner != runner.Name {
				a = assignment{runner: runner.Name, since: now}
				c.assignedAt[chunk.Name] = a
			}
			if now.Sub(a.since) > assignTimeout {
				if c.unassign(ctx, chunk) {
					klog.Infof("Took back chunk %s that runner %s did not start", chunk.Name, runner.Name)
					delete(c.assignedAt, chunk.Name)
					continue
				}
			}
		}
		if schedule.HoldsSlot(chunk) {
			light := schedule.IsLight(chunk)
			*s.free(light) -= 1
			if !light {
				s.load[schedule.SourceHost(chunk)]++
			}
		}
		if chunk.Status.Phase == v1alpha1.ChunkPhaseRunning {
			if host := schedule.SourceHost(chunk); host != "" {
				running[hostKey{runner: runner.Name, host: host}]++
			}
		}
	}
	return s, nil
}

// forgetAssignments drops the records of chunks no longer assigned and waiting.
func (c *ChunkSchedulerController) forgetAssignments() {
	for name, a := range c.assignedAt {
		chunk, err := c.chunkInformer.Lister().Get(name)
		if err != nil || chunk.Status.HandlerName != a.runner || chunk.Status.Phase != v1alpha1.ChunkPhasePending {
			delete(c.assignedAt, name)
		}
	}
}

func (c *ChunkSchedulerController) unassign(ctx context.Context, chunk *v1alpha1.Chunk) bool {
	chunk = chunk.DeepCopy()
	chunk.Status.HandlerName = ""
	chunk.Status.Phase = v1alpha1.ChunkPhasePending
	chunk.Status.Conditions = nil
	_, err := c.client.TaskV1alpha1().Chunks().UpdateStatus(ctx, chunk, metav1.UpdateOptions{})
	if err != nil {
		if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			klog.Warningf("Failed to take back chunk %s: %v", chunk.Name, err)
		}
		return false
	}
	return true
}

// releaseRunner returns the chunks of a runner that stopped reporting itself to
// the queue, marks the runner Unknown, and deletes it once it has been gone long enough.
func (c *ChunkSchedulerController) releaseRunner(ctx context.Context, runner *v1alpha1.Runner, now time.Time) {
	chunks, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkByHandlerIndex, runner.Name)
	if err != nil {
		klog.Errorf("failed to list chunks of runner %s: %v", runner.Name, err)
		return
	}
	for _, chunk := range chunks {
		switch chunk.Status.Phase {
		case v1alpha1.ChunkPhasePending, v1alpha1.ChunkPhaseRunning, v1alpha1.ChunkPhaseUnknown:
		default:
			continue
		}
		if c.unassign(ctx, chunk) {
			klog.Infof("Released chunk %s of runner %s, which stopped reporting", chunk.Name, runner.Name)
		}
	}

	c.stats.forget(runner.Name)
	if c.sinceHeartbeat(runner, now) > runnerGCAfter {
		c.deleteRunner(ctx, runner)
		return
	}
	if runner.Status.Phase != v1alpha1.RunnerPhaseUnknown {
		c.markUnknown(ctx, runner)
	}
}

// markUnknown sets the phase of a runner that stopped reporting itself to Unknown,
// as the node lifecycle controller does for a node whose kubelet went silent.
func (c *ChunkSchedulerController) markUnknown(ctx context.Context, runner *v1alpha1.Runner) {
	runner = runner.DeepCopy()
	runner.Status.Phase = v1alpha1.RunnerPhaseUnknown
	runner.Status.Conditions = v1alpha1.AppendConditions(runner.Status.Conditions, v1alpha1.Condition{
		Type:    v1alpha1.RunnerConditionNotResponding,
		Message: fmt.Sprintf("runner stopped reporting itself, last heartbeat at %s", runner.Status.HeartbeatTime.UTC().Format(time.RFC3339)),
	})
	_, err := c.client.TaskV1alpha1().Runners().UpdateStatus(ctx, runner, metav1.UpdateOptions{})
	if err != nil {
		if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			klog.Warningf("Failed to mark runner %s unknown: %v", runner.Name, err)
		}
		return
	}
	klog.Infof("Marked runner %s unknown, last heartbeat at %s", runner.Name, runner.Status.HeartbeatTime)
}

// deleteRunner removes a runner gone for longer than runnerGCAfter.
func (c *ChunkSchedulerController) deleteRunner(ctx context.Context, runner *v1alpha1.Runner) {
	rv := runner.ResourceVersion
	err := c.client.TaskV1alpha1().Runners().Delete(ctx, runner.Name, metav1.DeleteOptions{
		Preconditions: &metav1.Preconditions{ResourceVersion: &rv},
	})
	if err != nil {
		if !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			klog.Warningf("Failed to delete runner %s: %v", runner.Name, err)
		}
		return
	}
	klog.Infof("Deleted runner %s, gone since %s", runner.Name, runner.Status.HeartbeatTime)
}

// assign hands the pending chunks, in queue order, to the runners with free slots.
func (c *ChunkSchedulerController) assign(ctx context.Context, slots []*runnerSlots, now time.Time) {
	hasFree := func() bool {
		for _, s := range slots {
			// A saturated runner still takes light chunks: in its own light slots, or in shared ones.
			if (s.heavy > 0 && (!s.saturated || s.shared)) || (!s.shared && s.light > 0) {
				return true
			}
		}
		return false
	}
	if !hasFree() {
		return
	}

	all, err := c.chunkInformer.Lister().List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to list chunks: %v", err)
		return
	}
	var pending []*v1alpha1.Chunk
	for _, chunk := range all {
		if schedule.IsUnassignedPending(chunk) {
			pending = append(pending, chunk)
		}
	}
	if len(pending) == 0 {
		return
	}
	schedule.SortPending(pending, schedulerShuffleWindow)
	// Ties go to a random runner, so equal runners share the work.
	rand.Shuffle(len(slots), func(i, j int) { slots[i], slots[j] = slots[j], slots[i] })

	type binding struct {
		chunk *v1alpha1.Chunk
		slots *runnerSlots
	}
	var bindings []binding
	var candidates []*runnerSlots
	resetBearers := map[string]struct{}{}
	for _, chunk := range pending {
		if !hasFree() {
			break
		}
		light := schedule.IsLight(chunk)
		hosts := schedule.Hosts(chunk)
		candidates = candidates[:0]
		for _, s := range slots {
			if *s.free(light) <= 0 || (!light && s.saturated) || c.stats.throttled(s.name, hosts, now) {
				continue
			}
			candidates = append(candidates, s)
		}
		if len(candidates) == 0 {
			continue
		}
		var best *runnerSlots
		var bestSpeed float64
		if light {
			// Light chunks only ask their source: any runner with a free slot will do.
			for _, s := range candidates {
				if best == nil || *s.free(light) > *best.free(light) {
					best = s
				}
			}
		} else {
			best, bestSpeed = c.pickBySpeed(candidates, schedule.SourceHost(chunk), now)
		}

		if chunk.Spec.BearerName != "" {
			bearer, err := c.bearerInformer.Lister().Get(chunk.Spec.BearerName)
			if err == nil {
				switch schedule.CheckBearer(bearer, now) {
				case schedule.BearerNoToken:
					continue
				case schedule.BearerExpired:
					if _, ok := resetBearers[bearer.Name]; !ok && bearer.Status.Phase == v1alpha1.BearerPhaseSucceeded {
						resetBearers[bearer.Name] = struct{}{}
						c.resetBearer(ctx, bearer)
					}
					continue
				}
			}
		}
		if schedule.CheckPredecessor(chunk, c.chunkInformer.Lister()) != schedule.PredecessorReady {
			continue
		}

		*best.free(light) -= 1
		if !light {
			best.addLoad(schedule.SourceHost(chunk), bestSpeed)
		}
		bindings = append(bindings, binding{chunk: chunk, slots: best})
	}
	if len(bindings) == 0 {
		return
	}

	var (
		wg       sync.WaitGroup
		mut      sync.Mutex
		assigned int
		sem      = make(chan struct{}, schedulerAssignConcurrency)
	)
	for _, b := range bindings {
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer func() {
				<-sem
				wg.Done()
			}()
			chunk := b.chunk.DeepCopy()
			chunk.Status.HandlerName = b.slots.name
			chunk.Status.Phase = v1alpha1.ChunkPhasePending
			_, err := c.client.TaskV1alpha1().Chunks().UpdateStatus(ctx, chunk, metav1.UpdateOptions{})
			if err != nil {
				// A runner claiming chunks itself got there first, or the chunk changed.
				if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
					klog.Warningf("Failed to assign chunk %s to runner %s: %v", chunk.Name, b.slots.name, err)
				}
				return
			}
			mut.Lock()
			assigned++
			mut.Unlock()
		}()
	}
	wg.Wait()
	klog.Infof("Assigned %d/%d chunks to %d runners: pending=%d", assigned, len(bindings), len(slots), len(pending))
}

// pickBySpeed picks the runner a chunk downloading from host should get the most
// speed on: what one chunk of the runner got from the host lately, shared with the
// chunks of that host it already holds. A runner never measured with the host, or
// measured long ago, is expected to do as well as the measured ones on average, so
// it gets chunks and is measured. Ties go to the runner with the most free slots.
// It returns the runner and the speed the chunk is expected to get.
func (c *ChunkSchedulerController) pickBySpeed(candidates []*runnerSlots, host string, now time.Time) (*runnerSlots, float64) {
	perChunk := make([]float64, len(candidates))
	var sum float64
	var known int
	for i, s := range candidates {
		speed, ok := s.reported[host]
		if !ok {
			speed, ok = c.stats.perChunk(s.name, host, now)
		}
		if ok {
			perChunk[i] = speed
			sum += speed
			known++
		}
	}
	prior := 1.0
	if known > 0 {
		prior = sum / float64(known)
	}

	var best *runnerSlots
	var bestScore, bestSpeed float64
	for i, s := range candidates {
		speed := perChunk[i]
		if speed == 0 {
			speed = prior
		}
		score := speed / float64(1+s.load[host])
		if best == nil || score > bestScore || (score == bestScore && s.heavy > best.heavy) {
			best, bestScore, bestSpeed = s, score, speed
		}
	}
	if known == 0 {
		// Nothing is known of the host: count no speed against bandwidth.
		bestSpeed = 0
	}
	return best, bestSpeed
}

func (c *ChunkSchedulerController) resetBearer(ctx context.Context, bearer *v1alpha1.Bearer) {
	_, err := utils.UpdateResourceStatusWithRetry(ctx, c.client.TaskV1alpha1().Bearers(), bearer, func(bearer *v1alpha1.Bearer) *v1alpha1.Bearer {
		if bearer.Status.Phase == v1alpha1.BearerPhaseSucceeded && schedule.CheckBearer(bearer, c.now()) == schedule.BearerExpired {
			bearer.Status.HandlerName = ""
			bearer.Status.Phase = v1alpha1.BearerPhasePending
		}
		return bearer
	})
	if err != nil {
		klog.Warningf("Failed to reset bearer %s: %v", bearer.Name, err)
	}
}
