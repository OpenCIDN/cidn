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
	"maps"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	informers "github.com/OpenCIDN/cidn/pkg/informers/externalversions/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	"k8s.io/apimachinery/pkg/api/equality"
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
	// schedulerMinInterval is the least time between the end of a scheduling pass
	// and the start of the next, when events keep coming.
	schedulerMinInterval = 50 * time.Millisecond
	// schedulerShuffleWindow is the window schedule.SortPending shuffles within.
	schedulerShuffleWindow = 32
	// schedulerProbeInterval is how often the scheduler asks the apiserver whether it
	// still answers, and schedulerProbeTimeout how long it waits for the answer.
	schedulerProbeInterval = 5 * time.Second
	schedulerProbeTimeout  = 5 * time.Second
	// schedulerContactGap is how long the scheduler may go without an answer from the
	// apiserver before it counts as having been cut off. It leaves a runner that
	// reports every RunnerTimeout/3 at most time to be heard before RunnerTimeout.
	schedulerContactGap = 15 * time.Second
	// assumeTTL is how long the scheduler counts an assignment it wrote that its
	// cache does not show, from when it decided on it. One still being written
	// counts until the write returns, however long that takes.
	assumeTTL = 30 * time.Second
	// assignWriteTimeout bounds the write of one assignment, so an assignment the
	// apiserver does not answer stops counting against its runner.
	assignWriteTimeout = 30 * time.Second
	// assignTimeout is how long a chunk stays assigned to a runner that does not start it.
	assignTimeout = time.Minute
	// runnerGCAfter is how long after its last heartbeat was seen a Runner object is deleted.
	runnerGCAfter = 2 * time.Hour
	// schedulerAssignConcurrency bounds the assignments written at once.
	schedulerAssignConcurrency = 16
	// assignRetryDelay is how long after an assignment failed to be written the
	// scheduler passes again. Nothing else may ask for that pass: a write that
	// failed changed nothing, so no event follows it. Not at once, so an apiserver
	// refusing the writes is not asked again as fast as it refuses.
	assignRetryDelay = time.Second
	// leftLogInterval is how often at most the scheduler says why it left chunks
	// in the queue while slots were free.
	leftLogInterval = 10 * time.Second
	// starvationAge is how long a chunk may wait in the queue before it no longer
	// waits only for the chunks of higher priority: it also competes, oldest first,
	// for the share of the assignments starvationShare gives to the starving.
	starvationAge = 10 * time.Minute
	// starvationShare is one in how many assignments, counted across passes, goes to
	// the chunk waiting longest past starvationAge, as long as any does.
	starvationShare = 4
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
	// stats is what the runners reported of each host.
	stats *runnerStats
	// heartbeats is when each runner's heartbeat was last seen to change.
	heartbeats map[string]heartbeat
	// heard is the runners found reporting themselves when read from the apiserver
	// after the cache showed them silent, by name, with their UID. The next pass
	// counts them as just heard from, so a cache behind does not have them read
	// again every pass.
	heardMu sync.Mutex
	heard   map[string]types.UID
	// assumed is the assignments the scheduler wrote, or is writing, that its cache
	// does not show yet, by chunk name. Passes can follow each other faster than the
	// cache follows the writes; without them the next pass would fill the same slots
	// again. A pass assumes an assignment before writing it, and the write, which
	// runs on its own, drops it if it fails.
	assumedMu sync.Mutex
	assumed   map[string]*assumedAssignment
	// writes counts the assignment writes in flight, at most
	// schedulerAssignConcurrency at once by writeSem.
	writes   sync.WaitGroup
	writeSem chan struct{}
	// tasks runs the other writes the passes decide on, off the passes.
	tasks *taskQueue
	// sinceStarved is the assignments made by priority since the last one made to
	// a starving chunk, up to starvationShare-1. Counted across passes: a pass
	// often fills only the one slot a finished chunk freed.
	sinceStarved int
	// lastContact is when the apiserver last answered the scheduler's probe.
	lastContact time.Time
	// left is what the last pass left in the queue while slots were free, and
	// leftLoggedAt when the scheduler last said so.
	left         leftPending
	leftLoggedAt time.Time
	// done closes once the scheduler started by Start has stopped.
	done chan struct{}
}

// contact tells whether the apiserver answers the scheduler, asking it at most
// every schedulerProbeInterval, and for how long the scheduler was cut off from
// it until now, if it was: the apiserver did not answer, or the scheduler did not
// run, for longer than schedulerContactGap. While cut off, the scheduler's cache stands still and the
// runners' heartbeats may not get through either, so every runner looks silent
// at once; that silence says nothing about the runners.
func (c *ChunkSchedulerController) contact(ctx context.Context, now time.Time) (connected bool, cutOff time.Duration) {
	since := now.Sub(c.lastContact)
	if !c.lastContact.IsZero() && since < schedulerProbeInterval {
		return true, 0
	}
	probeCtx, cancel := context.WithTimeout(ctx, schedulerProbeTimeout)
	defer cancel()
	_, err := c.client.TaskV1alpha1().Runners().List(probeCtx, metav1.ListOptions{Limit: 1})
	if err != nil {
		klog.Warningf("The apiserver does not answer the chunk scheduler, not scheduling: %v", err)
		return false, 0
	}
	if !c.lastContact.IsZero() && since > schedulerContactGap {
		cutOff = since
	}
	c.lastContact = now
	return true, cutOff
}

// forgive counts every runner as just heard from, and every assignment as just
// made, after the scheduler was cut off from the apiserver: the runners get a full
// timeout to report again before their chunks are released.
func (c *ChunkSchedulerController) forgive(now time.Time) {
	for name, h := range c.heartbeats {
		h.seen = now
		c.heartbeats[name] = h
	}
	for name, a := range c.assignedAt {
		a.since = now
		c.assignedAt[name] = a
	}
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
	c.heardMu.Lock()
	for name, uid := range c.heard {
		if h, ok := c.heartbeats[name]; ok && h.uid == uid {
			h.seen = now
			c.heartbeats[name] = h
		}
	}
	clear(c.heard)
	c.heardMu.Unlock()
}

// sinceHeartbeat is how long ago the runner's heartbeat was last seen to change.
func (c *ChunkSchedulerController) sinceHeartbeat(runner *v1alpha1.Runner, now time.Time) time.Duration {
	h, ok := c.heartbeats[runner.Name]
	if !ok {
		return 0
	}
	return now.Sub(h.seen)
}

// assumedAssignment is an assignment the scheduler wrote: the chunk as the cache
// held it when the scheduler assigned it, the runner it went to, and when.
// written is set, under assumedMu, once the write succeeded.
type assumedAssignment struct {
	chunk   *v1alpha1.Chunk
	runner  string
	at      time.Time
	written bool
}

// forgetAssumed drops the assumed assignments the cache has caught up with: the
// chunk is gone, or the cache holds another version of it than the one assigned
// from, which then tells who holds the chunk. One the cache does not show past
// assumeTTL is dropped too, but not while it is being written: it would free its
// slot, and the chunk, for another assignment the write may still beat.
func (c *ChunkSchedulerController) forgetAssumed(now time.Time) {
	c.assumedMu.Lock()
	defer c.assumedMu.Unlock()
	for name, a := range c.assumed {
		cached, err := c.chunkInformer.Lister().Get(name)
		if err != nil || !schedule.IsUnassignedPending(cached) ||
			cached.ResourceVersion != a.chunk.ResourceVersion || (a.written && now.Sub(a.at) > assumeTTL) {
			delete(c.assumed, name)
		}
	}
}

// assumedByRunner returns the chunks assumed assigned to each runner, and the
// names of all the chunks assumed assigned.
func (c *ChunkSchedulerController) assumedByRunner() (map[string][]*v1alpha1.Chunk, map[string]struct{}) {
	c.assumedMu.Lock()
	defer c.assumedMu.Unlock()
	byRunner := map[string][]*v1alpha1.Chunk{}
	names := make(map[string]struct{}, len(c.assumed))
	for name, a := range c.assumed {
		byRunner[a.runner] = append(byRunner[a.runner], a.chunk)
		names[name] = struct{}{}
	}
	return byRunner, names
}

func (c *ChunkSchedulerController) assume(name string, a *assumedAssignment) {
	c.assumedMu.Lock()
	defer c.assumedMu.Unlock()
	c.assumed[name] = a
}

// unassume drops the assumed assignment a, the one its write failed for; not
// another assumed since for the same chunk.
func (c *ChunkSchedulerController) unassume(name string, a *assumedAssignment) {
	c.assumedMu.Lock()
	defer c.assumedMu.Unlock()
	if c.assumed[name] == a {
		delete(c.assumed, name)
	}
}

// wrote marks the assumed assignment a written.
func (c *ChunkSchedulerController) wrote(a *assumedAssignment) {
	c.assumedMu.Lock()
	defer c.assumedMu.Unlock()
	a.written = true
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
		assumed:        map[string]*assumedAssignment{},
		heartbeats:     map[string]heartbeat{},
		heard:          map[string]types.UID{},
		writeSem:       make(chan struct{}, schedulerAssignConcurrency),
		sinceStarved:   starvationShare - 1,
		tasks:          newTaskQueue(),
	}
	c.stats = newRunnerStats()
	addChunkIndexers(c.chunkInformer.Informer())

	// Only the changes that can let a chunk be assigned start a pass. The progress
	// every running chunk reports and the heartbeat every runner sends do not: under
	// load they come many times a second, and would keep the scheduler passing all
	// the time. Nor do the steps every chunk takes that leave its slot taken: its
	// assignment by this scheduler reaching the cache, and its runner starting it.
	// A pass already counted both. What they tell, as a runner gone silent, the
	// pass every schedulerResync sees.
	c.chunkInformer.Informer().AddEventHandler(c.chunkEvents())
	c.bearerInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldBearer, ok1 := oldObj.(*v1alpha1.Bearer)
			bearer, ok2 := newObj.(*v1alpha1.Bearer)
			if !ok1 || !ok2 || bearerSchedulingChanged(oldBearer, bearer) {
				c.enqueue()
			}
		},
		DeleteFunc: func(obj interface{}) { c.enqueue() },
	})
	c.runnerInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldRunner, ok1 := oldObj.(*v1alpha1.Runner)
			runner, ok2 := newObj.(*v1alpha1.Runner)
			if !ok1 || !ok2 || runnerSchedulingChanged(oldRunner, runner) {
				c.enqueue()
			}
		},
		DeleteFunc: func(obj interface{}) { c.enqueue() },
	})
	return c
}

// chunkEvents asks for a pass on every chunk added or deleted, and on the updates
// chunkSchedulingChanged lets through.
func (c *ChunkSchedulerController) chunkEvents() cache.ResourceEventHandlerFuncs {
	return cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) { c.enqueue() },
		UpdateFunc: func(oldObj, newObj interface{}) {
			oldChunk, ok1 := oldObj.(*v1alpha1.Chunk)
			chunk, ok2 := newObj.(*v1alpha1.Chunk)
			if !ok1 || !ok2 || c.chunkSchedulingChanged(oldChunk, chunk) {
				c.enqueue()
			}
		},
		DeleteFunc: func(obj interface{}) { c.enqueue() },
	}
}

// chunkSchedulingChanged reports whether a chunk update can change what the
// scheduler assigns. Three kinds of update can:
//
//   - The chunk comes into the queue, or, waiting in it, changes what the queue
//     orders it by or what it waits for: its priority, its retries, its bearer or
//     its predecessor.
//   - The chunk leaves the queue other than by an assignment of this scheduler
//     that holds its slot, as one made by another controller manager or claimed
//     by a runner itself. Its successors may go now, and its slot was not counted.
//   - The chunk gives up the slot of the runner holding it: it is taken back or
//     handed to another runner, it is done, or it finished its transfer and waits
//     for its predecessor. A change of phase that leaves it no longer taking the
//     runner's bandwidth does too, as when it starts with its source read
//     already; the progress that does the same is left to the pass every
//     schedulerResync, as before.
//
// The others leave what a pass found as it was. A chunk this scheduler assigned
// counted against its runner's slot, and as started for its successors, from the
// pass that assigned it, so its assignment reaching the cache frees and readies
// nothing; nor does its runner starting it, as it held the slot already. A
// running chunk reporting progress does not either.
func (c *ChunkSchedulerController) chunkSchedulingChanged(old, chunk *v1alpha1.Chunk) bool {
	switch {
	case schedule.IsUnassignedPending(chunk):
		return !schedule.IsUnassignedPending(old) ||
			old.Status.Retry != chunk.Status.Retry ||
			old.Spec.Priority != chunk.Spec.Priority ||
			old.Spec.BearerName != chunk.Spec.BearerName ||
			old.Spec.Sha256PartialPreviousName != chunk.Spec.Sha256PartialPreviousName
	case schedule.IsUnassignedPending(old):
		return !holdsSlotOf(chunk, chunk.Status.HandlerName) || !c.assumedTo(chunk.Name, chunk.Status.HandlerName)
	}
	if runner := old.Status.HandlerName; holdsSlotOf(old, runner) && !holdsSlotOf(chunk, runner) {
		return true
	}
	return old.Status.Phase != chunk.Status.Phase &&
		schedule.TakesBandwidth(old) && !schedule.TakesBandwidth(chunk)
}

// holdsSlotOf reports whether the chunk takes a slot of the named runner, as a
// pass counts them: assigned to it, not done, and not only waiting for its
// predecessor.
func holdsSlotOf(chunk *v1alpha1.Chunk, runner string) bool {
	return runner != "" && chunk.Status.HandlerName == runner && schedule.HoldsSlot(chunk)
}

// assumedTo reports whether the scheduler assigned the chunk to the runner, and
// still counts the assignment as assumed. Its informer handlers run after the
// cache is updated, so a pass may have dropped the assignment in forgetAssumed
// already: that only makes the scheduler pass once more.
func (c *ChunkSchedulerController) assumedTo(name, runner string) bool {
	c.assumedMu.Lock()
	defer c.assumedMu.Unlock()
	a, ok := c.assumed[name]
	return ok && a.runner == runner
}

// bearerSchedulingChanged reports whether a bearer update can let its chunks start.
func bearerSchedulingChanged(old, bearer *v1alpha1.Bearer) bool {
	return old.Status.Phase != bearer.Status.Phase ||
		!equality.Semantic.DeepEqual(old.Status.TokenInfo, bearer.Status.TokenInfo)
}

// runnerSchedulingChanged reports whether a runner update can change what it is
// assigned: not its heartbeat, throughput and hosts, which it reports every few
// seconds, but whether it takes chunks and how many.
func runnerSchedulingChanged(old, runner *v1alpha1.Runner) bool {
	return old.UID != runner.UID ||
		old.Status.Phase != runner.Status.Phase ||
		old.Spec.Unschedulable != runner.Spec.Unschedulable ||
		!maps.Equal(old.Status.Capacity, runner.Status.Capacity)
}

func (c *ChunkSchedulerController) enqueue() {
	select {
	case c.signal <- struct{}{}:
	default:
	}
}

// Start starts the scheduler.
func (c *ChunkSchedulerController) Start(ctx context.Context) error {
	c.done = make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		c.tasks.run(ctx)
	}()
	go func() {
		defer wg.Done()
		c.run(ctx)
		c.writes.Wait()
	}()
	go func() {
		wg.Wait()
		close(c.done)
	}()
	return nil
}

// Shutdown hands back the chunks assigned to runners and not started, once the
// scheduler has stopped. Only a scheduler takes such a chunk back: were this the
// last one, as when the controller manager is rolled back to a version that leaves
// the chunks to the runners, a chunk assigned to a runner that is gone would wait
// forever. Another scheduler still running assigns them again.
func (c *ChunkSchedulerController) Shutdown(ctx context.Context) error {
	if c.done != nil {
		select {
		case <-c.done:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	// The writes the last passes decided on and did not get to.
	c.tasks.drain(ctx)
	chunks, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkQueuedIndex, chunkAssignedValue)
	if err != nil {
		return err
	}
	handedBack := 0
	for _, chunk := range chunks {
		if c.unassign(ctx, chunk) {
			handedBack++
		}
	}
	// The assignments the cache does not show yet.
	c.assumedMu.Lock()
	assumed := maps.Clone(c.assumed)
	c.assumedMu.Unlock()
	for name, a := range assumed {
		chunk, err := c.client.TaskV1alpha1().Chunks().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			continue
		}
		if chunk.Status.HandlerName == a.runner && chunk.Status.Phase == v1alpha1.ChunkPhasePending && c.unassign(ctx, chunk) {
			handedBack++
		}
	}
	if handedBack != 0 {
		klog.Infof("Handed back %d chunks assigned to runners and not started", handedBack)
	}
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
		start := time.Now()
		c.reconcile(ctx)
		end := time.Now()
		select {
		case <-c.signal:
		case <-time.After(schedulerResync):
		case <-ctx.Done():
			return
		}
		if wait := passDelay(time.Since(end), end.Sub(start)); wait > 0 {
			select {
			case <-time.After(wait):
			case <-ctx.Done():
				return
			}
		}
	}
}

// passDelay is how long the scheduler waits before the pass an event asked for,
// sinceLast after the last pass ended, which took lastDuration. An event that
// comes while the scheduler is idle starts a pass at once: a chunk that could run
// right away would otherwise wait in the queue for nothing. Events that keep
// coming share a pass every schedulerMinInterval, or every lastDuration if passes
// take longer than that, as with a very long queue, so that the scheduler spends
// at most half its time passing.
func passDelay(sinceLast, lastDuration time.Duration) time.Duration {
	return max(max(schedulerMinInterval, lastDuration)-sinceLast, 0)
}

// runnerSlots is the free capacity of one runner during a scheduling pass.
type runnerSlots struct {
	name   string
	runner *v1alpha1.Runner
	heavy  int64
	light  int64
	// capacity is the slots for chunks with a destination it has in all, free or not.
	capacity int64
	// shared means chunks without a destination take the same slots as the others.
	shared bool
	// saturated means the runner downloads near its bandwidth capacity already.
	saturated bool
	// bandwidth is the runner's bandwidth capacity, 0 if unknown, and ingress
	// its download speed plus what the chunks assigned in this pass should add.
	// The download speed is the more of what the runner reported in its last
	// heartbeat and what the chunks it downloads, or is about to, should get:
	// the heartbeat shows the chunks assigned in earlier passes only once they
	// have run for a while.
	bandwidth float64
	ingress   float64
	// load is the number of chunks with a destination it holds, by source host.
	load map[string]int
	// fetching is the number of those it downloads, or is about to, by source
	// host: those of load that take its bandwidth.
	fetching map[string]int
}

// setIngress sets the runner's download speed, and whether that fills its bandwidth.
func (s *runnerSlots) setIngress(ingress float64) {
	s.ingress = ingress
	s.saturated = s.ingress >= bandwidthSaturation*s.bandwidth
}

// addLoad counts a chunk with a destination assigned to the runner, expected to
// download at speed, and marks the runner saturated once that fills its bandwidth.
// The next pass counts the chunk among those the runner is about to download.
func (s *runnerSlots) addLoad(host string, speed float64) {
	s.load[host]++
	s.fetching[host]++
	if s.bandwidth > 0 {
		s.setIngress(s.ingress + speed)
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
	connected, cutOff := c.contact(ctx, now)
	if !connected {
		return
	}
	runners, err := c.runnerInformer.Lister().List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to list runners: %v", err)
		return
	}

	c.observeHeartbeats(runners, now)
	if cutOff > 0 {
		klog.Infof("The chunk scheduler was cut off from the apiserver for %s: giving %d runners a new timeout", cutOff, len(runners))
		c.forgive(now)
	}

	c.forgetAssumed(now)
	assumed, assumedNames := c.assumedByRunner()

	var slots []*runnerSlots
	for _, runner := range runners {
		if since := c.sinceHeartbeat(runner, now); since > schedule.RunnerTimeout {
			c.stats.forget(runner.Name)
			// A runner already Unknown is also timed by its own heartbeat, which
			// may be off by its clock but not by hours: the time the scheduler saw
			// it starts again with every restart of the controller manager.
			gc := since > runnerGCAfter ||
				(runner.Status.Phase == v1alpha1.RunnerPhaseUnknown && now.Sub(runner.Status.HeartbeatTime.Time) > runnerGCAfter)
			runner := runner
			c.tasks.add("release/"+runner.Name, func(ctx context.Context) {
				c.releaseRunner(ctx, runner, gc)
			})
			continue
		}
		s, err := c.runnerSlots(runner, now, assumed[runner.Name])
		if err != nil {
			klog.Errorf("failed to count chunks of runner %s: %v", runner.Name, err)
			continue
		}
		if runner.Status.Phase != v1alpha1.RunnerPhaseReady || runner.Spec.Unschedulable {
			continue
		}
		slots = append(slots, s)
	}
	c.takeBackStale(now)
	c.forgetAssignments()
	// Taken once every runner reported its hosts in this pass.
	priors := c.expectIngress(slots, now)
	c.stats.expire(now)

	var left leftPending
	if len(slots) != 0 {
		left = c.assign(ctx, slots, assumedNames, priors, now)
	}
	c.reportLeft(left, now)
}

// leftPending is the queued chunks a pass looked at and left though a slot of
// their kind is still free after it, by what kept them. They wait for something
// else than a slot; a queue that is only longer than the free slots leaves none.
type leftPending struct {
	// bearer is the chunks whose bearer has no token to use yet.
	bearer int
	// predecessor is the chunks whose predecessor waits in the queue itself.
	predecessor int
	// throttled is the chunks whose hosts throttle every runner with a free slot,
	// and hosts some of those hosts.
	throttled int
	hosts     []string
	// limited is the runners with free slots that take no transfer, being at
	// their bandwidth, while chunks wait.
	limited int
}

func (l leftPending) any() bool {
	return l.bearer != 0 || l.predecessor != 0 || l.throttled != 0 || l.limited != 0
}

func (l leftPending) String() string {
	var parts []string
	if l.bearer != 0 {
		parts = append(parts, fmt.Sprintf("%d wait for a bearer token", l.bearer))
	}
	if l.predecessor != 0 {
		parts = append(parts, fmt.Sprintf("%d wait for their predecessor to be assigned", l.predecessor))
	}
	if l.throttled != 0 {
		parts = append(parts, fmt.Sprintf("%d have every free runner throttled by their hosts (%s)", l.throttled, strings.Join(l.hosts, ", ")))
	}
	if l.limited != 0 {
		parts = append(parts, fmt.Sprintf("%d runners with free slots take no transfer, being at their bandwidth", l.limited))
	}
	return strings.Join(parts, "; ")
}

// leftReason is what keeps a queued chunk from a free slot.
type leftReason int

const (
	leftBearer leftReason = iota + 1
	leftPredecessor
	leftThrottled
)

// leftChunk is why a pass left a chunk, and the kind of slot the chunk takes.
type leftChunk struct {
	reason leftReason
	light  bool
}

// leftHostsShown bounds the throttling hosts a pass names.
const leftHostsShown = 3

// reportLeft records what the pass left in the queue while slots were free, and
// says so every leftLogInterval at most: a chunk pending next to idle runners
// otherwise looks like one the scheduler forgot.
func (c *ChunkSchedulerController) reportLeft(left leftPending, now time.Time) {
	c.left = left
	if !left.any() || (!c.leftLoggedAt.IsZero() && now.Sub(c.leftLoggedAt) < leftLogInterval) {
		return
	}
	c.leftLoggedAt = now
	klog.Infof("Chunks left pending with slots free: %s", left)
}

// runnerSlots counts the runner's free slots, and queues taking back the chunks
// assigned to it that it has not started for too long; they count as held until
// the cache shows them taken back. Its download speed is the one the runner
// reported, until expectIngress counts what its chunks should get.
// assumed is the chunks assigned to it that the cache does not show yet.
func (c *ChunkSchedulerController) runnerSlots(runner *v1alpha1.Runner, now time.Time, assumed []*v1alpha1.Chunk) (*runnerSlots, error) {
	chunksCap, lightCap, shared := schedule.Capacity(runner)
	s := &runnerSlots{
		name:     runner.Name,
		runner:   runner,
		heavy:    chunksCap,
		light:    lightCap,
		capacity: chunksCap,
		shared:   shared,
	}
	s.load = map[string]int{}
	s.fetching = map[string]int{}
	if bandwidth := schedule.Bandwidth(runner); bandwidth > 0 {
		s.bandwidth = float64(bandwidth)
		s.setIngress(float64(runner.Status.Throughput.Ingress))
	}
	chunks, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkByHandlerIndex, runner.Name)
	if err != nil {
		return nil, err
	}
	// downloading is the number of chunks the runner downloads from each source host.
	downloading := map[string]int{}
	for _, chunk := range chunks {
		if schedule.HoldsSlot(chunk) {
			light := schedule.IsLight(chunk)
			*s.free(light) -= 1
			if !light {
				s.load[schedule.SourceHost(chunk)]++
			}
		}
		if schedule.TakesBandwidth(chunk) {
			s.fetching[schedule.SourceHost(chunk)]++
		}
		if schedule.IsDownloading(chunk) {
			if host := schedule.SourceHost(chunk); host != "" {
				downloading[host]++
			}
		}
	}
	// The chunks just assigned to the runner, which the cache does not show yet.
	// The cache holds them unassigned, so the loop above did not count them.
	for _, chunk := range assumed {
		light := schedule.IsLight(chunk)
		*s.free(light) -= 1
		if !light {
			s.load[schedule.SourceHost(chunk)]++
			s.fetching[schedule.SourceHost(chunk)]++
		}
	}
	c.stats.report(runner, downloading, now)
	return s, nil
}

// expectIngress counts against the bandwidth of each runner that has one what the
// chunks it downloads, or is about to, should get, where that is more than the
// download speed it reported. A pass counts the speed each chunk it assigns
// should get, and stops at the bandwidth; the next pass, a few milliseconds
// later, would otherwise find the bandwidth free again and fill the runner's
// other slots, as the runner's heartbeat, every few seconds and smoothed, shows
// those chunks only once they have run for a while. Counted from the chunks the
// runner holds, as the cache shows them, and from the assumed ones, the speed
// needs nothing kept between passes, and holds after the controller restarts.
// It returns what a runner that reported no speed with a host is expected to get
// from it, by host, for the pass to count the chunks it assigns by; nil if no
// runner has a bandwidth.
func (c *ChunkSchedulerController) expectIngress(slots []*runnerSlots, now time.Time) (priors map[string]float64) {
	for _, s := range slots {
		if s.bandwidth <= 0 {
			continue
		}
		if priors == nil {
			priors = c.stats.priors(now)
		}
		var expected float64
		for host, n := range s.fetching {
			expected += c.stats.expected(s.name, host, n, priors[host], now)
		}
		if expected > s.ingress {
			s.setIngress(expected)
		}
	}
	return priors
}

// takeBackStale queues taking back the chunks assigned and not started for longer
// than assignTimeout, whoever they were assigned to. A runner that is gone is
// included: one shutting down releases its chunks and then deletes its Runner,
// and an assignment written in between would otherwise wait forever, as only the
// scheduler takes back a chunk assigned and not started. They count against their
// runner's slots until the cache shows them taken back.
func (c *ChunkSchedulerController) takeBackStale(now time.Time) {
	chunks, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkQueuedIndex, chunkAssignedValue)
	if err != nil {
		klog.Errorf("failed to list assigned chunks: %v", err)
		return
	}
	for _, chunk := range chunks {
		runner := chunk.Status.HandlerName
		a, ok := c.assignedAt[chunk.Name]
		if !ok || a.runner != runner {
			a = assignment{runner: runner, since: now}
			c.assignedAt[chunk.Name] = a
		}
		if now.Sub(a.since) <= assignTimeout {
			continue
		}
		c.tasks.add("unassign/"+chunk.Name, func(ctx context.Context) {
			if c.unassign(ctx, chunk) {
				klog.Infof("Took back chunk %s that runner %s did not start", chunk.Name, runner)
			}
		})
	}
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
// the queue, marks the runner Unknown, and, with gc, deletes it as gone long enough.
//
// The chunks it holds when it is found silent are all released, and the runner is
// marked Unknown once they are. From then on only the chunks assigned and not
// started are: nothing is assigned to an Unknown runner, so a chunk running under
// its name was claimed by a runner that claims chunks itself, as an older version
// started under the same name after a rollback, which reports no Runner and is not
// silent at all. The ReleaseChunkController still takes those back if they stall.
//
// It acts only once stillSilent finds the runner as the pass saw it, and acts on
// the runner as read then.
func (c *ChunkSchedulerController) releaseRunner(ctx context.Context, seen *v1alpha1.Runner, gc bool) {
	chunks, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkByHandlerIndex, seen.Name)
	if err != nil {
		klog.Errorf("failed to list chunks of runner %s: %v", seen.Name, err)
		return
	}
	unknown := seen.Status.Phase == v1alpha1.RunnerPhaseUnknown
	var release []*v1alpha1.Chunk
	for _, chunk := range chunks {
		switch chunk.Status.Phase {
		case v1alpha1.ChunkPhasePending:
		case v1alpha1.ChunkPhaseRunning, v1alpha1.ChunkPhaseUnknown:
			if unknown {
				continue
			}
		default:
			continue
		}
		release = append(release, chunk)
	}
	if len(release) == 0 && unknown && !gc {
		return
	}
	runner, silent := c.stillSilent(ctx, seen)
	if !silent {
		return
	}

	released := true
	for _, chunk := range release {
		if c.unassign(ctx, chunk) {
			klog.Infof("Released chunk %s of runner %s, which stopped reporting", chunk.Name, runner.Name)
		} else {
			released = false
		}
	}

	if gc {
		c.deleteRunner(ctx, runner)
		return
	}
	// Not before its chunks are released: the next pass tries the rest again.
	if !unknown && released {
		c.markUnknown(ctx, runner)
	}
}

// stillSilent reads the runner from the apiserver before the scheduler acts on it
// as silent. The pass judged it by the cache, which may be behind, as when the
// watch of the runners is stuck: then every runner would look silent. And the
// runner may have reported itself since the pass. One whose UID or heartbeat is not
// the one the pass saw is left alone, and counts as just heard from.
func (c *ChunkSchedulerController) stillSilent(ctx context.Context, seen *v1alpha1.Runner) (*v1alpha1.Runner, bool) {
	getCtx, cancel := context.WithTimeout(ctx, assignWriteTimeout)
	defer cancel()
	runner, err := c.client.TaskV1alpha1().Runners().Get(getCtx, seen.Name, metav1.GetOptions{})
	if err != nil {
		if !apierrors.IsNotFound(err) {
			klog.Warningf("Failed to read runner %s: %v", seen.Name, err)
		}
		return nil, false
	}
	if runner.UID != seen.UID || !runner.Status.HeartbeatTime.Equal(&seen.Status.HeartbeatTime) {
		klog.Infof("Runner %s reported itself at %s, after the heartbeat the cache shows: leaving it be", runner.Name, runner.Status.HeartbeatTime)
		c.heardMu.Lock()
		c.heard[runner.Name] = runner.UID
		c.heardMu.Unlock()
		return nil, false
	}
	return runner, true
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

// openSlots tells whether any runner takes chunks with a destination, and any
// takes chunks without one. A saturated runner still takes light chunks: in its
// own light slots, or in shared ones.
func openSlots(slots []*runnerSlots) (heavy, light bool) {
	for _, s := range slots {
		if s.heavy > 0 && !s.saturated {
			heavy = true
		}
		if (s.shared && s.heavy > 0) || (!s.shared && s.light > 0) {
			light = true
		}
		if heavy && light {
			break
		}
	}
	return heavy, light
}

// bandwidthLimited counts the runners with free slots for chunks with a
// destination that take none, being saturated.
func bandwidthLimited(slots []*runnerSlots) (limited int) {
	for _, s := range slots {
		if s.heavy > 0 && s.saturated {
			limited++
		}
	}
	return limited
}

// route is what decides which runners a chunk may go to: whether it is light, and
// the hosts it talks to, which may throttle runners.
type route struct {
	light bool
	hosts string
}

// assign hands the pending chunks, in queue order, to the runners with free slots.
//
// The queue order is priority first, so chunks of a lower priority wait while
// higher ones keep coming. Once a chunk has waited starvationAge it also takes
// part in a second lane, the one waiting longest first, which gets one in
// starvationShare of the assignments, counted across passes: the starving get
// through however busy the queue is, and priority orders the rest. A backlog
// older than starvationAge stays in the priority lane too, so it is still
// ordered by priority.
//
// A pass takes chunks from the queue only while a slot is free for a kind of
// chunk the queue still has, and skips a chunk that cannot go anywhere cheaply:
// the checks that need no runner come first, and once a route found no runner,
// the chunks on the same route are skipped without asking the runners again;
// within a pass slots only fill up. For the same reason a kind of chunk with no
// slot free when the pass starts does not go in the queue at all. Runners
// usually have light slots free while all their others are taken, and the pass
// would otherwise take every chunk with a destination out of the queue only to
// skip it.
// assumed is the chunks assigned already that the cache does not show so, and
// priors what expectIngress returned.
// It returns what it left in the queue though slots were free.
func (c *ChunkSchedulerController) assign(ctx context.Context, slots []*runnerSlots, assumed map[string]struct{}, priors map[string]float64, now time.Time) leftPending {
	openHeavy, openLight := openSlots(slots)
	limited := 0
	if !openHeavy && !openLight {
		if limited = bandwidthLimited(slots); limited == 0 {
			return leftPending{}
		}
	}

	// The index holds the queue, so a pass does not walk the chunks that run or are done.
	pending, err := chunksByIndex(c.chunkInformer.Informer().GetIndexer(), chunkQueuedIndex, chunkQueuedValue)
	if err != nil {
		klog.Errorf("failed to list pending chunks: %v", err)
		return leftPending{}
	}
	queued := len(pending)
	if queued <= len(assumed) && allAssumed(pending, assumed) {
		// Nothing waits, or only for the cache to catch up.
		return leftPending{}
	}
	if !openHeavy && !openLight {
		// The only free slots are those of runners at their bandwidth.
		return leftPending{limited: limited}
	}
	// Only the kinds of chunk with a slot free go in the lanes. remHeavy and
	// remLight count the chunks of each kind the priority lane has left.
	var remHeavy, remLight int
	kept := pending[:0]
	for _, chunk := range pending {
		if schedule.IsLight(chunk) {
			if !openLight {
				continue
			}
			remLight++
		} else {
			if !openHeavy {
				continue
			}
			remHeavy++
		}
		kept = append(kept, chunk)
	}
	pending = kept
	var overdue []*v1alpha1.Chunk
	for _, chunk := range pending {
		if now.Sub(schedule.QueueTime(chunk)) > starvationAge {
			overdue = append(overdue, chunk)
		}
	}
	starved := schedule.NewOldestFirstQueue(overdue)
	queue := schedule.NewPendingQueue(pending, schedulerShuffleWindow)
	// Ties go to a random runner, so equal runners share the work.
	rand.Shuffle(len(slots), func(i, j int) { slots[i], slots[j] = slots[j], slots[i] })

	type binding struct {
		chunk *v1alpha1.Chunk
		slots *runnerSlots
	}
	var bindings []binding
	// bound is the chunks assigned in this pass.
	bound := map[string]struct{}{}
	// successors is the chunks skipped for their predecessor, by its name. They
	// are taken right after it, should it be assigned in this pass, so a blob's
	// parts are assigned together instead of one pass after another.
	successors := map[string][]*v1alpha1.Chunk{}
	var next []*v1alpha1.Chunk
	blocked := map[route]struct{}{}
	var candidates []*runnerSlots
	// left is why each chunk the pass looked at and did not assign was left,
	// if not for want of a slot. By name: the two lanes may hand out a chunk twice.
	left := map[string]leftChunk{}
	// The pass ends once the priority lane has no chunk left of the kinds whose
	// slots are still free. The starving lane holds only chunks the priority lane
	// holds too, so every chunk of those kinds it may still hold was looked at
	// already, and fits no better now: slots only fill up. Only a chunk whose
	// predecessor was assigned since may fit now, and those wait in next.
	for (openHeavy && remHeavy > 0) || (openLight && remLight > 0) || (len(next) > 0 && (openHeavy || openLight)) {
		var chunk *v1alpha1.Chunk
		fromStarved := false
		if n := len(next); n > 0 {
			chunk, next = next[n-1], next[:n-1]
		} else if starved.Len() > 0 && c.sinceStarved >= starvationShare-1 {
			chunk, fromStarved = starved.Next(), true
		} else if chunk = queue.Next(); chunk == nil {
			break
		} else if schedule.IsLight(chunk) {
			remLight--
		} else {
			remHeavy--
		}
		if _, ok := bound[chunk.Name]; ok {
			// Taken in the other lane already.
			continue
		}
		if _, ok := assumed[chunk.Name]; ok {
			// Assigned already; the cache has not caught up.
			continue
		}
		light := schedule.IsLight(chunk)
		if (light && !openLight) || (!light && !openHeavy) {
			continue
		}

		if chunk.Spec.BearerName != "" {
			bearer, err := c.bearerInformer.Lister().Get(chunk.Spec.BearerName)
			if err == nil {
				switch schedule.CheckBearer(bearer, now) {
				case schedule.BearerNoToken:
					left[chunk.Name] = leftChunk{leftBearer, light}
					continue
				case schedule.BearerExpired:
					if bearer.Status.Phase == v1alpha1.BearerPhaseSucceeded {
						c.tasks.add("bearer/"+bearer.Name, func(ctx context.Context) {
							c.resetBearer(ctx, bearer)
						})
					}
					left[chunk.Name] = leftChunk{leftBearer, light}
					continue
				}
			}
		}
		switch schedule.CheckPredecessor(chunk, c.chunkInformer.Lister()) {
		case schedule.PredecessorReady:
		case schedule.PredecessorPending:
			prev := chunk.Spec.Sha256PartialPreviousName
			_, inPass := bound[prev]
			_, inFlight := assumed[prev]
			if !inPass && !inFlight {
				successors[prev] = append(successors[prev], chunk)
				// Unless its predecessor is assigned later in this pass.
				left[chunk.Name] = leftChunk{leftPredecessor, light}
				continue
			}
		default:
			continue
		}

		hosts := schedule.Hosts(chunk)
		r := route{light: light, hosts: strings.Join(hosts, " ")}
		if _, ok := blocked[r]; ok {
			left[chunk.Name] = leftChunk{leftThrottled, light}
			continue
		}
		candidates = candidates[:0]
		for _, s := range slots {
			if *s.free(light) <= 0 || (!light && s.saturated) || c.stats.throttled(s.name, hosts, now) {
				continue
			}
			candidates = append(candidates, s)
		}
		if len(candidates) == 0 {
			// Its kind of slot is free on some runner, or the pass would not have
			// come this far with the chunk: the hosts keep it from every such runner.
			blocked[r] = struct{}{}
			left[chunk.Name] = leftChunk{leftThrottled, light}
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
			host := schedule.SourceHost(chunk)
			best, bestSpeed = c.pickBySpeed(leastLoaded(candidates), host, priors[host], now)
		}

		*best.free(light) -= 1
		if !light {
			best.addLoad(schedule.SourceHost(chunk), bestSpeed)
		}
		if *best.free(light) <= 0 || best.saturated {
			openHeavy, openLight = openSlots(slots)
		}
		bindings = append(bindings, binding{chunk: chunk, slots: best})
		bound[chunk.Name] = struct{}{}
		delete(left, chunk.Name)
		if fromStarved {
			c.sinceStarved = 0
		} else if c.sinceStarved < starvationShare-1 {
			c.sinceStarved++
		}
		if waiting := successors[chunk.Name]; len(waiting) > 0 {
			delete(successors, chunk.Name)
			// Taken last first: put the earliest in the queue on top.
			for i := len(waiting) - 1; i >= 0; i-- {
				next = append(next, waiting[i])
			}
		}
	}
	// Only the chunks whose kind of slot is still free once the pass is done: the
	// others would have found none by now, whatever else kept them, as their
	// predecessor may have.
	var summary leftPending
	for _, l := range left {
		if (l.light && !openLight) || (!l.light && !openHeavy) {
			continue
		}
		switch l.reason {
		case leftBearer:
			summary.bearer++
		case leftPredecessor:
			summary.predecessor++
		case leftThrottled:
			summary.throttled++
		}
	}
	if summary.throttled != 0 {
		for r := range blocked {
			if (r.light && openLight) || (!r.light && openHeavy) {
				summary.hosts = append(summary.hosts, r.hosts)
			}
		}
		slices.Sort(summary.hosts)
		summary.hosts = summary.hosts[:min(len(summary.hosts), leftHostsShown)]
	}
	if queued > len(bindings)+len(assumed) {
		// Chunks stay queued, and not only until the cache shows them assigned.
		summary.limited = bandwidthLimited(slots)
	}
	if len(bindings) == 0 {
		return summary
	}

	// The writes run on their own, so a slow apiserver does not hold up the next
	// pass. Each assignment counts as assumed from now, so the next pass does not
	// fill its slot again; a write that fails drops it.
	for _, b := range bindings {
		a := &assumedAssignment{chunk: b.chunk, runner: b.slots.name, at: now}
		c.assume(b.chunk.Name, a)
		c.writes.Add(1)
		go func() {
			defer c.writes.Done()
			select {
			case c.writeSem <- struct{}{}:
			case <-ctx.Done():
				c.unassume(b.chunk.Name, a)
				return
			}
			defer func() { <-c.writeSem }()
			chunk := b.chunk.DeepCopy()
			chunk.Status.HandlerName = b.slots.name
			chunk.Status.Phase = v1alpha1.ChunkPhasePending
			writeCtx, cancel := context.WithTimeout(ctx, assignWriteTimeout)
			_, err := c.client.TaskV1alpha1().Chunks().UpdateStatus(writeCtx, chunk, metav1.UpdateOptions{})
			cancel()
			if err == nil {
				c.wrote(a)
			} else {
				c.unassume(b.chunk.Name, a)
				// A runner claiming chunks itself got there first, or the chunk changed.
				if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
					klog.Warningf("Failed to assign chunk %s to runner %s: %v", chunk.Name, b.slots.name, err)
				}
				// The chunk is back in the queue with its slot free, and no event
				// need come to say so.
				time.AfterFunc(assignRetryDelay, c.enqueue)
			}
		}()
	}
	klog.Infof("Assigning %d chunks to %d runners: pending=%d", len(bindings), len(slots), queued)
	return summary
}

// allAssumed reports whether every queued chunk is one assigned already that the
// cache does not show so.
func allAssumed(pending []*v1alpha1.Chunk, assumed map[string]struct{}) bool {
	for _, chunk := range pending {
		if _, ok := assumed[chunk.Name]; !ok {
			return false
		}
	}
	return true
}

// leastLoaded narrows the candidates, in place, to those with the least share of
// their slots taken, so that transfers spread over the runners in proportion to
// their capacity: one goes to an idle runner before it joins the transfers of
// another, and to a runner a quarter full before one half full. The speed a
// runner was measured at tells how much it was given to do as much as how fast it
// is, so going by it first keeps giving the busiest runner more while the others
// wait; it decides among runners as loaded as each other. A runner that is
// faster still gets more, as its slots free sooner.
func leastLoaded(candidates []*runnerSlots) []*runnerSlots {
	var least *runnerSlots
	n := 0
	for _, s := range candidates {
		// taken/capacity compared as cross products: every candidate has a slot
		// free, and so a capacity above 0.
		var cmp int64
		if least != nil {
			cmp = (s.capacity-s.heavy)*least.capacity - (least.capacity-least.heavy)*s.capacity
		}
		switch {
		case least == nil || cmp < 0:
			least = s
			candidates[0] = s
			n = 1
		case cmp == 0:
			candidates[n] = s
			n++
		}
	}
	return candidates[:n]
}

// pickBySpeed picks the runner a chunk downloading from host should get the most
// speed on. A runner whose m chunks from the host got perChunk each lately got
// m*perChunk in all; the n chunks of the host it holds now, those assigned in
// this pass included, share that with one more: perChunk*m/(n+1). That falls with
// each chunk the pass adds, as the total it was measured at does not grow with
// them. The chunk is expected to get no more than one got lately, as when the
// runner holds fewer than it was measured with: the host may limit a connection.
// A runner that reported no speed with the host lately is expected to do as well
// as the others on average, so it gets chunks and reports one; whether the host
// limits a connection or a runner is not known of it, so its chunks of the host
// share that speed, which spreads them over such runners. Ties go to the runner
// with the most free slots.
// It returns the runner and the speed the chunk should add to its download, which
// the pass counts against the runner's bandwidth: what it is expected to get as
// the one after the chunks the runner downloads from the host, or is about to.
// Those done downloading, which it is picked with, share no download with it.
// Counted so, the speed adds up to what expectIngress counts for the chunks in
// the next pass. A runner that reported no speed with the host counts prior, what
// the runners that reported one get on average, the candidates or not.
func (c *ChunkSchedulerController) pickBySpeed(candidates []*runnerSlots, host string, prior float64, now time.Time) (*runnerSlots, float64) {
	perChunk := make([]float64, len(candidates))
	sharedBy := make([]int, len(candidates))
	var sum float64
	var known int
	for i, s := range candidates {
		if speed, m, ok := c.stats.perChunk(s.name, host, now); ok {
			perChunk[i], sharedBy[i] = speed, m
			sum += speed
			known++
		}
	}
	candidatesPrior := 1.0
	if known > 0 {
		candidatesPrior = sum / float64(known)
	}

	var best int
	var bestScore float64
	for i, s := range candidates {
		n := s.load[host]
		var score float64
		if speed := perChunk[i]; speed > 0 {
			score = chunkSpeed(speed, sharedBy[i], n)
		} else {
			score = chunkSpeed(candidatesPrior, 1, n)
		}
		if i == 0 || score > bestScore || (score == bestScore && s.heavy > candidates[best].heavy) {
			best, bestScore = i, score
		}
	}
	s := candidates[best]
	if perChunk[best] > 0 {
		return s, chunkSpeed(perChunk[best], sharedBy[best], s.fetching[host])
	}
	// The runner reported no speed with the host. Where no runner did, prior is
	// 0, and no speed counts against its bandwidth.
	return s, chunkSpeed(prior, 1, s.fetching[host])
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
