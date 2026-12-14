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
	"crypto/sha256"
	"encoding"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"math/rand"
	"net/http"
	"os"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	informers "github.com/OpenCIDN/cidn/pkg/informers/externalversions/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/schedule"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	"github.com/OpenCIDN/cidn/pkg/versions"
	"github.com/wzshiming/ioswmr"
	"golang.org/x/sync/errgroup"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

var (
	ErrBearerNotReady = errors.New("bearer is not ready")
	ErrAuthentication = errors.New("authentication error")
)

var staleResetAfter = 2 * time.Minute

var uploadRetryInterval = 5 * time.Second

// idleWarnAfter is how long a runner that never got a chunk waits before it says so.
var idleWarnAfter = 5 * time.Minute

// rejectAssignedAfter is how long an assigned chunk waits for a slot before the
// runner hands it back.
var rejectAssignedAfter = 10 * time.Second

// ChunkRunner executes Chunk tasks
type ChunkRunner struct {
	handlerName string
	client      versioned.Interface
	// bearers caches the bearers read for the chunks that need one.
	bearers        bearerCache
	httpClient     *http.Client
	signal         chan struct{}
	updateDuration time.Duration
	concurrencySem chan struct{}
	// lightSem holds the chunks without a destination (bearer tokens, HEAD probes), so they
	// do not wait behind long transfers. Nil means they share concurrencySem.
	lightSem chan struct{}

	// assignedInformer watches only the chunks whose handler is this runner: the
	// ones a controller assigned to it, and the ones it runs, as a kubelet watches
	// only the pods bound to its node.
	assignedInformer informers.ChunkInformer
	assignedFactory  externalversions.SharedInformerFactory

	activeMut sync.Mutex
	active    map[string]struct{}
	// cancels stops the processing of each chunk being processed.
	cancels map[string]context.CancelFunc

	// waiting is when each assigned chunk without a slot was first seen.
	waitingMut sync.Mutex
	waiting    map[string]time.Time

	// meter measures the transfers with each host for the runner's heartbeat.
	meter *meter

	// idleSince is when the worker started, until a chunk is assigned or the
	// runner has said that none was. Only the worker reads and writes it.
	idleSince time.Time

	// stopWorker stops the worker started by Start, and workerDone closes once it
	// has stopped; both are nil before Start.
	stopWorker context.CancelFunc
	workerDone chan struct{}
}

// NewChunkRunner creates a new Runner instance
func NewChunkRunner(
	handlerName string,
	clientset versioned.Interface,
	sharedInformerFactory externalversions.SharedInformerFactory,
	updateDuration time.Duration,
	concurrency int,
	lightConcurrency int,
) *ChunkRunner {
	r := &ChunkRunner{
		handlerName:    handlerName,
		client:         clientset,
		bearers:        bearerCache{m: map[string]cachedBearer{}},
		httpClient:     http.DefaultClient,
		signal:         make(chan struct{}, 1),
		updateDuration: updateDuration,
		concurrencySem: make(chan struct{}, concurrency),
		active:         map[string]struct{}{},
		cancels:        map[string]context.CancelFunc{},
		meter:          newMeter(),
	}
	if lightConcurrency > 0 {
		r.lightSem = make(chan struct{}, lightConcurrency)
	}
	r.assignedFactory = externalversions.NewSharedInformerFactoryWithOptions(clientset, 0,
		externalversions.WithTweakListOptions(func(opt *metav1.ListOptions) {
			opt.FieldSelector = "status.handlerName=" + handlerName
		}))
	r.assignedInformer = r.assignedFactory.Task().V1alpha1().Chunks()
	// The watch also holds the chunks the runner finished, until they are deleted:
	// it cannot leave them out, as a chunk leaving it is one taken from the runner.
	// The index keeps the ones to start apart from them.
	_ = r.assignedInformer.Informer().AddIndexers(cache.Indexers{assignedPendingIndex: func(obj interface{}) ([]string, error) {
		if chunk, ok := obj.(*v1alpha1.Chunk); ok && chunk.Status.Phase == v1alpha1.ChunkPhasePending {
			return []string{assignedPendingIndex}, nil
		}
		return nil, nil
	}})
	r.assignedInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		// Only a chunk to start wakes the worker: not the progress the chunks the
		// runner runs report. A slot freed wakes it from where it is freed.
		AddFunc: func(obj interface{}) {
			if isPending(obj) {
				r.enqueueChunk()
			}
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			if isPending(newObj) {
				r.enqueueChunk()
			}
		},
		// The informer watches the chunks of this runner only, so a chunk leaves
		// it when it is deleted or its handler changes.
		DeleteFunc: func(obj interface{}) {
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			if chunk, ok := obj.(*v1alpha1.Chunk); ok {
				r.stopLost(chunk.Name)
			}
			r.enqueueChunk()
		},
	})

	return r
}

// assignedPendingIndex holds the assigned chunks still to start.
const assignedPendingIndex = "pending"

func isPending(obj interface{}) bool {
	chunk, ok := obj.(*v1alpha1.Chunk)
	return ok && chunk.Status.Phase == v1alpha1.ChunkPhasePending
}

// assignedWriteTimeout bounds a write the worker waits for, so a request the
// apiserver does not answer does not stop it, nor Release, which waits for it.
const assignedWriteTimeout = 10 * time.Second

func (r *ChunkRunner) markActive(name string) bool {
	r.activeMut.Lock()
	defer r.activeMut.Unlock()
	if _, ok := r.active[name]; ok {
		return false
	}
	r.active[name] = struct{}{}
	return true
}

func (r *ChunkRunner) unmarkActive(name string) {
	r.activeMut.Lock()
	defer r.activeMut.Unlock()
	delete(r.active, name)
}

func (r *ChunkRunner) isActive(name string) bool {
	r.activeMut.Lock()
	defer r.activeMut.Unlock()
	_, ok := r.active[name]
	return ok
}

// setCancel records how to stop the processing of a chunk, until the returned func is called.
func (r *ChunkRunner) setCancel(name string, cancel context.CancelFunc) (clear func()) {
	r.activeMut.Lock()
	defer r.activeMut.Unlock()
	r.cancels[name] = cancel
	return func() {
		r.activeMut.Lock()
		defer r.activeMut.Unlock()
		delete(r.cancels, name)
	}
}

// stopLost stops processing a chunk that is no longer this runner's: a controller
// took it back, as from a runner it no longer hears, or it was deleted. Otherwise
// the runner would go on transferring it, next to the runner it went to, until
// its next progress update is refused.
func (r *ChunkRunner) stopLost(name string) {
	// Assigned to this runner again meanwhile: the processing goes on with it.
	if chunk, err := r.assignedInformer.Lister().Get(name); err == nil && chunk.Status.HandlerName == r.handlerName {
		return
	}
	r.activeMut.Lock()
	cancel := r.cancels[name]
	r.activeMut.Unlock()
	if cancel != nil {
		klog.Infof("Chunk %s is no longer this runner's, stopping it", name)
		cancel()
	}
}

func (r *ChunkRunner) enqueueChunk() {
	select {
	case r.signal <- struct{}{}:
	default:
	}
}

// Release stops starting chunks, then releases the chunks the runner holds.
// The worker stops first: one that went on, as when the runner stops at the end
// of --duration while the context it started with is still live, could start a
// chunk assigned after the list below, which would then run nowhere once the
// runner exits.
func (r *ChunkRunner) Release(ctx context.Context) error {
	if r.stopWorker != nil {
		r.stopWorker()
		select {
		case <-r.workerDone:
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	list, err := r.client.TaskV1alpha1().Chunks().List(ctx, metav1.ListOptions{FieldSelector: "status.handlerName=" + r.handlerName})
	if err != nil {
		return fmt.Errorf("failed to list chunks: %w", err)
	}

	var wg sync.WaitGroup

	for index := range list.Items {
		chunk := &list.Items[index]
		if !r.holdsChunk(chunk) {
			continue
		}

		klog.Infof("Releasing chunk %s (current phase: %s)", chunk.Name, chunk.Status.Phase)
		wg.Add(1)
		go func(chunk *v1alpha1.Chunk) {
			defer wg.Done()

			_, err := utils.UpdateResourceStatusWithRetry(ctx, r.client.TaskV1alpha1().Chunks(), chunk, func(chunk *v1alpha1.Chunk) *v1alpha1.Chunk {
				if !r.holdsChunk(chunk) {
					return chunk
				}
				chunk.Status.HandlerName = ""
				chunk.Status.Phase = v1alpha1.ChunkPhasePending
				chunk.Status.Conditions = nil
				return chunk
			})
			if err != nil {
				klog.Errorf("failed to release chunk %s: %v", chunk.Name, err)
			}
		}(chunk)
	}

	wg.Wait()

	return nil
}

func (r *ChunkRunner) holdsChunk(chunk *v1alpha1.Chunk) bool {
	if chunk.Status.HandlerName != r.handlerName {
		return false
	}
	switch chunk.Status.Phase {
	case v1alpha1.ChunkPhasePending, v1alpha1.ChunkPhaseRunning, v1alpha1.ChunkPhaseUnknown:
		return true
	}
	return false
}

// Shutdown stops the runner
func (r *ChunkRunner) Shutdown(ctx context.Context) error {
	return r.Release(ctx)
}

// Start starts the runner
func (r *ChunkRunner) Start(ctx context.Context) error {
	ctx, r.stopWorker = context.WithCancel(ctx)
	r.workerDone = make(chan struct{})
	r.assignedFactory.Start(ctx.Done())
	go func() {
		defer close(r.workerDone)
		if cache.WaitForCacheSync(ctx.Done(), r.assignedInformer.Informer().HasSynced) {
			r.releaseOrphans(ctx)
		}
		r.runWorker(ctx)
	}()

	return nil
}

// releaseOrphans returns to the queue the chunks this runner holds as running from
// before it restarted, instead of leaving them until a controller notices.
func (r *ChunkRunner) releaseOrphans(ctx context.Context) {
	chunks, err := r.assignedInformer.Lister().List(labels.Everything())
	if err != nil {
		klog.Errorf("failed to list assigned chunks: %v", err)
		return
	}
	for _, chunk := range chunks {
		if chunk.Status.HandlerName != r.handlerName || r.isActive(chunk.Name) {
			continue
		}
		if chunk.Status.Phase != v1alpha1.ChunkPhaseRunning && chunk.Status.Phase != v1alpha1.ChunkPhaseUnknown {
			continue
		}
		chunk := chunk.DeepCopy()
		chunk.Status.HandlerName = ""
		chunk.Status.Phase = v1alpha1.ChunkPhasePending
		chunk.Status.Conditions = nil
		_, err := r.client.TaskV1alpha1().Chunks().UpdateStatus(ctx, chunk, metav1.UpdateOptions{})
		if err != nil {
			klog.Warningf("Failed to release orphaned chunk %s: %v", chunk.Name, err)
			continue
		}
		klog.Infof("Released chunk %s left from before the runner restarted", chunk.Name)
	}
}

func (r *ChunkRunner) runWorker(ctx context.Context) {
	r.idleSince = time.Now()
	for r.processNextItem(ctx) {
	}
}

// waitSignal waits for a chunk to start or a slot to free, or a while; it returns false once ctx ends.
func (r *ChunkRunner) waitSignal(ctx context.Context) bool {
	select {
	case <-r.signal:
	case <-time.After(5 * time.Second):
	case <-ctx.Done():
		return false
	}
	return true
}

// runChunk processes the chunk, returning when it is done or only waits for its
// predecessor, which needs no slot. The returned channel closes once the chunk
// is done.
func (r *ChunkRunner) runChunk(c *v1alpha1.Chunk) <-chan struct{} {
	continues := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.process(continues, c.DeepCopy())
	}()
	continues <- struct{}{}
	close(continues)
	return done
}

// handleAssigned starts the chunks a controller assigned to this runner, as far as
// slots are free. Like a kubelet refusing a pod it has no room for, it hands back a
// chunk that found no slot for rejectAssignedAfter, so the controller assigns it
// elsewhere; the short wait rides out the moments the controller's count of free
// slots lags behind.
// cb returns once the chunk needs its slot no more, with a channel that closes
// once the chunk is done, or nil if it is done already. The chunk stays active
// until then, so one handed back and assigned to this runner again meanwhile
// is not started a second time next to itself.
func (r *ChunkRunner) handleAssigned(ctx context.Context, cb func(*v1alpha1.Chunk) <-chan struct{}) int {
	objs, err := r.assignedInformer.Informer().GetIndexer().ByIndex(assignedPendingIndex, assignedPendingIndex)
	if err != nil {
		klog.Errorf("failed to list assigned chunks: %v", err)
		return 0
	}
	var assigned []*v1alpha1.Chunk
	for _, obj := range objs {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if ok && chunk.Status.HandlerName == r.handlerName &&
			chunk.Status.Phase == v1alpha1.ChunkPhasePending &&
			!r.isActive(chunk.Name) {
			assigned = append(assigned, chunk.DeepCopy())
		}
	}
	if len(assigned) == 0 {
		return 0
	}
	schedule.SortPending(assigned, 1)

	now := time.Now()
	r.waitingMut.Lock()
	waiting := make(map[string]time.Time, len(assigned))
	for _, chunk := range assigned {
		since, ok := r.waiting[chunk.Name]
		if !ok {
			since = now
		}
		waiting[chunk.Name] = since
	}
	r.waiting = waiting
	r.waitingMut.Unlock()

	// The slots are taken in order; the writes that start the chunks run at once,
	// as a runner with many slots may start many chunks.
	var acquired atomic.Int32
	var writes sync.WaitGroup
	for _, chunk := range assigned {
		sem := r.semFor(chunk)
		select {
		case sem <- struct{}{}:
		default:
			if now.Sub(waiting[chunk.Name]) >= rejectAssignedAfter {
				writes.Add(1)
				go func() {
					defer writes.Done()
					r.reject(ctx, chunk)
				}()
			}
			continue
		}
		if !r.markActive(chunk.Name) {
			<-sem
			continue
		}
		writes.Add(1)
		go func() {
			chunk.Status.Phase = v1alpha1.ChunkPhaseRunning
			writeCtx, cancel := context.WithTimeout(ctx, assignedWriteTimeout)
			updated, err := r.client.TaskV1alpha1().Chunks().UpdateStatus(writeCtx, chunk, metav1.UpdateOptions{})
			cancel()
			if err != nil || updated.Status.HandlerName != r.handlerName {
				if err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
					klog.Warningf("Failed to start assigned chunk %s: %v", chunk.Name, err)
				}
				r.unmarkActive(chunk.Name)
				<-sem
				writes.Done()
				return
			}
			acquired.Add(1)
			writes.Done()
			var done <-chan struct{}
			defer func() {
				<-sem
				r.enqueueChunk()
				if done != nil {
					<-done
				}
				r.unmarkActive(updated.Name)
				r.enqueueChunk()
			}()
			done = cb(updated)
		}()
	}
	writes.Wait()
	if acquired := int(acquired.Load()); acquired != 0 {
		klog.Infof("Started %d/%d assigned chunks", acquired, len(assigned))
	}
	return int(acquired.Load())
}

// reject hands an assigned chunk back to the queue.
func (r *ChunkRunner) reject(ctx context.Context, chunk *v1alpha1.Chunk) {
	ctx, cancel := context.WithTimeout(ctx, assignedWriteTimeout)
	defer cancel()
	chunk = chunk.DeepCopy()
	chunk.Status.HandlerName = ""
	chunk.Status.Phase = v1alpha1.ChunkPhasePending
	_, err := r.client.TaskV1alpha1().Chunks().UpdateStatus(ctx, chunk, metav1.UpdateOptions{})
	if err != nil {
		if !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			klog.Warningf("Failed to hand back chunk %s: %v", chunk.Name, err)
		}
		return
	}
	klog.Infof("Handed back chunk %s: no free slot", chunk.Name)
}

func (r *ChunkRunner) processNextItem(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}

	r.handleAssigned(context.Background(), r.runChunk)
	r.warnIfNeverAssigned(time.Now())
	return r.waitSignal(ctx)
}

// warnIfNeverAssigned says, once, that the runner got no chunk since it started.
// A runner does not claim chunks itself, so with a controller manager too old to
// assign them it would otherwise sit idle without a word. It reports whether it warned.
func (r *ChunkRunner) warnIfNeverAssigned(now time.Time) bool {
	if r.idleSince.IsZero() {
		return false
	}
	if len(r.assignedInformer.Informer().GetIndexer().ListKeys()) != 0 {
		r.idleSince = time.Time{}
		return false
	}
	if now.Sub(r.idleSince) < idleWarnAfter {
		return false
	}
	r.idleSince = time.Time{}
	klog.Warningf("No chunk was assigned to runner %s in %s. Runners do not claim chunks themselves: the controller manager assigns them. "+
		"If chunks are pending, check that the controller manager is at a version that schedules chunks, "+
		"and that this runner's Runner object is Ready and not unschedulable.", r.handlerName, idleWarnAfter)
	return true
}

// buildRequest constructs an HTTP request from ChunkHTTP configuration
func (r *ChunkRunner) buildRequest(ctx context.Context, chunkHTTP *v1alpha1.ChunkHTTP, body io.Reader, contentLength int64) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, chunkHTTP.Request.Method, chunkHTTP.Request.URL, body)
	if err != nil {
		return nil, fmt.Errorf("failed to build request: %w", err)
	}

	// Set default headers
	req.Header.Set("Accept", "*/*")
	req.Header.Set("User-Agent", versions.DefaultUserAgent())
	if contentLength > 0 {
		req.ContentLength = contentLength
	} else if body != nil {
		// net/http would send this empty body chunked, without Content-Length.
		req.Body = http.NoBody
	}

	// Add custom headers from configuration
	for k, v := range chunkHTTP.Request.Headers {
		req.Header.Set(k, v)
	}

	return req, nil
}

// bearerCacheTTL is how long the runner uses a bearer it read before it reads it again.
const bearerCacheTTL = 30 * time.Second

type cachedBearer struct {
	bearer *v1alpha1.Bearer
	at     time.Time
}

// bearerCache holds the bearers the runner read. The runner reads the bearers
// its chunks need instead of watching them all: a controller assigns a chunk
// only once its bearer has a token, so the runner has nothing to wait for.
type bearerCache struct {
	mu sync.Mutex
	m  map[string]cachedBearer
}

func (b *bearerCache) get(name string, now time.Time) *v1alpha1.Bearer {
	b.mu.Lock()
	defer b.mu.Unlock()
	e, ok := b.m[name]
	if !ok || now.Sub(e.at) >= bearerCacheTTL {
		return nil
	}
	return e.bearer
}

func (b *bearerCache) put(bearer *v1alpha1.Bearer, now time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for name, e := range b.m {
		if now.Sub(e.at) >= bearerCacheTTL {
			delete(b.m, name)
		}
	}
	b.m[bearer.Name] = cachedBearer{bearer: bearer, at: now}
}

// forget drops a bearer that is no longer of use as read, so the next chunk reads it again.
func (b *bearerCache) forget(name string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	delete(b.m, name)
}

// getBearer returns the named bearer, read lately, as cached tells, or from the apiserver.
func (r *ChunkRunner) getBearer(ctx context.Context, name string) (bearer *v1alpha1.Bearer, cached bool, err error) {
	if bearer := r.bearers.get(name, time.Now()); bearer != nil {
		return bearer, true, nil
	}
	ctx, cancel := context.WithTimeout(ctx, assignedWriteTimeout)
	defer cancel()
	bearer, err = r.client.TaskV1alpha1().Bearers().Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return nil, false, err
	}
	r.bearers.put(bearer, time.Now())
	return bearer, false, nil
}

// resetBearer sets the bearer Pending, so a controller fetches a new token, unless
// it holds another token by now than the one found expiring.
func (r *ChunkRunner) resetBearer(ctx context.Context, bearer *v1alpha1.Bearer) error {
	ctx, cancel := context.WithTimeout(ctx, assignedWriteTimeout)
	defer cancel()
	token := bearer.Status.TokenInfo.Token
	_, err := utils.UpdateResourceStatusWithRetry(ctx, r.client.TaskV1alpha1().Bearers(), bearer, func(bearer *v1alpha1.Bearer) *v1alpha1.Bearer {
		if bearer.Status.TokenInfo == nil || bearer.Status.TokenInfo.Token == token {
			bearer.Status.HandlerName = ""
			bearer.Status.Phase = v1alpha1.BearerPhasePending
		}
		return bearer
	})
	r.bearers.forget(bearer.Name)
	return err
}

// tryAddBearer fetches the bearer token and adds the Authorization header to the chunk
func (r *ChunkRunner) tryAddBearer(ctx context.Context, chunk *v1alpha1.Chunk) error {
	if chunk.Spec.BearerName == "" {
		return nil
	}
	bearer, cached, err := r.getBearer(ctx, chunk.Spec.BearerName)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		// The apiserver did not answer: the chunk waits, as for a bearer not ready,
		// rather than fail.
		return fmt.Errorf("%w: reading bearer %s: %v", ErrBearerNotReady, chunk.Spec.BearerName, err)
	}
	if bearer == nil {
		return nil
	}
	if bearer.Status.Phase == v1alpha1.BearerPhaseFailed {
		errMsgs := make([]string, 0, len(bearer.Status.Conditions))
		for _, cond := range bearer.Status.Conditions {
			errMsgs = append(errMsgs, fmt.Sprintf("%s: %s", cond.Type, cond.Message))
		}
		return fmt.Errorf("%w: bearer failed phase: %s", ErrAuthentication, strings.Join(errMsgs, "; "))
	}
	if bearer.Status.TokenInfo == nil || bearer.Status.TokenInfo.Token == "" {
		if bearer.Status.Phase == v1alpha1.BearerPhaseSucceeded {
			return fmt.Errorf("bearer %s is in succeeded phase but has no token info", bearer.Name)
		}
		r.bearers.forget(bearer.Name)
		return fmt.Errorf("%w: bearer %s is not in succeeded phase (current: %s)", ErrBearerNotReady, bearer.Name, bearer.Status.Phase)
	}

	if chunk.Spec.Source.Request.Headers == nil {
		chunk.Spec.Source.Request.Headers = make(map[string]string)
	}
	chunk.Spec.Source.Request.Headers["Authorization"] = "Bearer " + bearer.Status.TokenInfo.Token

	issuedAt := bearer.Status.TokenInfo.IssuedAt.Time
	expiresIn := bearer.Status.TokenInfo.ExpiresIn

	if expiresIn > 0 && !issuedAt.IsZero() {
		since := time.Since(issuedAt)
		expires := time.Duration(expiresIn) * time.Second

		if since >= expires*3/4 && cached {
			// The bearer read a while ago may have a new token by now: read it again
			// before taking its token as expiring.
			r.bearers.forget(bearer.Name)
			return r.tryAddBearer(ctx, chunk)
		}

		if since >= expires {
			if err := r.resetBearer(ctx, bearer); err != nil {
				return err
			}
			return fmt.Errorf("%w: bearer %s token has expired", ErrBearerNotReady, bearer.Name)
		}

		if since >= expires*3/4 {
			if err := r.resetBearer(context.Background(), bearer); err != nil {
				klog.Errorf("Failed to update bearer %s status: %v", bearer.Name, err)
			}
		}
	}

	return nil
}

func (r *ChunkRunner) sourceRequest(ctx context.Context, chunk *v1alpha1.Chunk, s *state) (body io.ReadCloser, contentLength int64, truncated bool) {
	err := r.tryAddBearer(ctx, chunk)
	if err != nil {
		if errors.Is(err, ErrBearerNotReady) {
			// Release the chunk back to Pending state to wait for bearer to be ready
			s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
				klog.Infof("Releasing chunk %s because bearer is not ready", ss.Name)
				ss.Status.HandlerName = ""
				ss.Status.Phase = v1alpha1.ChunkPhasePending
				ss.Status.Conditions = nil
				return ss
			})
			return nil, 0, false
		} else if errors.Is(err, ErrAuthentication) {
			s.handleProcessError("AuthenticationError", err)
		} else {
			s.handleProcessError("BearerFetchError", err)
		}
		return nil, 0, false
	}

	srcReq, err := r.buildRequest(ctx, &chunk.Spec.Source, nil, 0)
	if err != nil {
		retry, err := utils.IsNetworkError(err)
		if retry {
			s.handleProcessErrorAndRetryable("BuildRequestNetworkError", err)
		} else {
			s.handleProcessError("BuildRequestError", err)
		}
		return nil, 0, false
	}

	srcResp, err := r.httpClient.Do(srcReq)
	headers := map[string]string{}
	if srcResp != nil {
		for k := range srcResp.Header {
			headers[strings.ToLower(k)] = srcResp.Header.Get(k)
		}
		// Recorded before any error, so a 429 or 5xx shows on the chunk too.
		s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
			ss.Status.SourceResponse = &v1alpha1.ChunkHTTPResponse{
				StatusCode: srcResp.StatusCode,
				Headers:    headers,
			}
			return ss
		})
		if until, ok := schedule.ThrottledUntil(srcResp.StatusCode, srcResp.Header.Get("Retry-After"), time.Now()); ok {
			r.meter.throttle(srcReq.URL.Host, v1alpha1.RunnerHostSource, until)
		}
	}
	retry, err := utils.IsHTTPResponseError(srcResp, err)
	if err != nil {
		if srcResp != nil && srcResp.Body != nil {
			srcResp.Body.Close()
		}
		if retry {
			s.handleProcessErrorAndRetryable("SourceRequestNetworkError", err)
		} else {
			s.handleProcessError("SourceRequestError", err)
		}
		return nil, 0, false
	}
	if chunk.Spec.Source.Response.StatusCode != 0 {
		if srcResp.StatusCode != chunk.Spec.Source.Response.StatusCode {
			if srcResp.StatusCode == http.StatusUnauthorized &&
				srcReq.Header.Get("Authorization") == "" &&
				chunk.Spec.BearerName != "" {
				err := fmt.Errorf("unauthorized access to source URL")
				s.handleProcessErrorAndRetryable("Unauthorized", err)
			} else {
				err := fmt.Errorf("unexpected status code: got %d, want %d",
					srcResp.StatusCode, chunk.Spec.Source.Response.StatusCode)
				s.handleProcessError("UnexpectedStatusCode", err)
			}
			if srcResp.Body != nil {
				srcResp.Body.Close()
			}
			return nil, 0, false
		}
	} else {
		if srcResp.StatusCode >= http.StatusMultipleChoices {
			if srcResp.StatusCode == http.StatusUnauthorized &&
				srcReq.Header.Get("Authorization") == "" &&
				chunk.Spec.BearerName != "" {
				err := fmt.Errorf("unauthorized access to source URL")
				s.handleProcessErrorAndRetryable("Unauthorized", err)
			} else {
				err := fmt.Errorf("source returned error status code: %d", srcResp.StatusCode)
				s.handleProcessError("ErrorStatusCode", err)
			}

			if srcResp.Body != nil {
				srcResp.Body.Close()
			}
			return nil, 0, false
		}
	}

	if srcResp.ContentLength > 0 &&
		chunk.Spec.Total > 0 &&
		srcResp.ContentLength != chunk.Spec.Total {
		err := fmt.Errorf("content length mismatch: got %d, want %d", srcResp.ContentLength, chunk.Spec.Total)
		s.handleProcessError("ContentLengthMismatch", err)

		if srcResp.Body != nil {
			srcResp.Body.Close()
		}
		return nil, 0, false
	}

	for k, v := range chunk.Spec.Source.Response.Headers {
		respVal := srcResp.Header.Get(k)
		if respVal != v {
			err := fmt.Errorf("header %s mismatch: got %s, want %s", k, respVal, v)
			s.handleProcessError("HeaderMismatch", err)

			if srcResp.Body != nil {
				srcResp.Body.Close()
			}
			return nil, 0, false
		}
	}

	if firstPart := chunk.Spec.FirstPart; firstPart != nil {
		total, acceptRanges := v1alpha1.ParseResponseHeaders(headers, firstPart.ForceAcceptRanges)
		skip := total > 0 && len(firstPart.ExistingSizes) != 0
		for _, size := range firstPart.ExistingSizes {
			skip = skip && size == total
		}
		if skip {
			srcResp.Body.Close()
			s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
				// A retried chunk may still carry the progress of an earlier attempt.
				ss.Status.SourceProgress = 0
				ss.Status.Skipped = true
				utils.SetChunkTerminalPhase(ss, v1alpha1.ChunkPhaseSucceeded)
				return ss
			})
			return nil, 0, false
		}
		chunksNumber, chunkSize := v1alpha1.ComputeChunkLayout(total, acceptRanges, firstPart.MinimumChunkSize, firstPart.ChunkSize, firstPart.ChunksNumber)
		if chunksNumber > 1 {
			return struct {
				io.Reader
				io.Closer
			}{io.LimitReader(srcResp.Body, chunkSize), srcResp.Body}, chunkSize, true
		}
	}

	return srcResp.Body, srcResp.ContentLength, false
}

func (r *ChunkRunner) destinationRequest(ctx context.Context, dest *v1alpha1.ChunkHTTP, dr *swmrCount, contentLength int64) (string, bool, error) {
	host := schedule.URLHost(dest.Request.URL)
	destReq, err := r.buildRequest(ctx, dest, dr.NewReader(r.meter.counter(host, v1alpha1.RunnerHostDestination)), contentLength)
	if err != nil {
		retry, err := utils.IsNetworkError(err)
		return "", retry, fmt.Errorf("failed to build destination request: %w", err)
	}

	destResp, err := r.httpClient.Do(destReq)
	if destResp != nil {
		if until, ok := schedule.ThrottledUntil(destResp.StatusCode, destResp.Header.Get("Retry-After"), time.Now()); ok {
			r.meter.throttle(host, v1alpha1.RunnerHostDestination, until)
		}
	}
	retry, err := utils.IsHTTPResponseError(destResp, err)
	if err != nil {
		if destResp != nil && destResp.Body != nil {
			destResp.Body.Close()
		}
		return "", retry, fmt.Errorf("failed to perform destination request: %w", err)
	}
	defer destResp.Body.Close()

	if dest.Response.StatusCode != 0 {
		if destResp.StatusCode != dest.Response.StatusCode {
			body, _ := io.ReadAll(destResp.Body)
			return "", false, fmt.Errorf("unexpected status code from destination: got %d, want %d, body: %s",
				destResp.StatusCode, dest.Response.StatusCode, string(body))
		}
	} else {
		if destResp.StatusCode >= http.StatusMultipleChoices {
			body, _ := io.ReadAll(destResp.Body)
			return "", false, fmt.Errorf("destination returned error status code: %d, body: %s", destResp.StatusCode, string(body))
		}
	}

	etag := destResp.Header.Get("ETag")
	if uetag, err := strconv.Unquote(etag); err == nil && uetag != "" {
		etag = uetag
	}

	if etag == "" {
		return "", false, fmt.Errorf("empty ETag received from destination")
	}

	return etag, false, nil
}

func (r *ChunkRunner) process(continues <-chan struct{}, chunk *v1alpha1.Chunk) {
	startTime := time.Now()
	klog.Infof("Processing chunk %s", chunk.Name)
	defer func() {
		duration := time.Since(startTime)
		klog.Infof("Finish processing chunk %s, took %s", chunk.Name, duration)
		<-continues
	}()

	s := newState(chunk)
	sourceHost := schedule.SourceHost(chunk)

	var gsr *readCount
	var gdrs []*swmrCount

	ctx, cancel := context.WithCancel(context.Background())
	defer r.setCancel(chunk.Name, cancel)()

	stopProgress := r.startProgressUpdater(ctx, cancel, s, &gsr, &gdrs)
	defer stopProgress()

	body, contentLength, truncated := r.sourceRequest(ctx, chunk, s)
	if body == nil {
		return
	}
	// Every Close of an HTTP/2 body credits its unread bytes to the connection.
	closeBody := sync.OnceFunc(func() { body.Close() })
	defer closeBody()

	if contentLength > 0 {
		if chunk.Spec.Total > 0 && contentLength != chunk.Spec.Total {
			err := fmt.Errorf("content length mismatch: got %d, want %d", contentLength, chunk.Spec.Total)
			s.handleProcessError("ContentLengthMismatch", err)
			return
		}
	} else {
		if chunk.Spec.Total > 0 {
			contentLength = chunk.Spec.Total
		}
	}

	if len(chunk.Spec.Destination) == 0 {
		if chunk.Spec.InlineResponseBody {
			body, err := io.ReadAll(body)
			if err != nil {
				s.handleProcessError("ReadSourceBodyError", err)
				return
			}
			s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
				ss.Status.ResponseBody = body
				utils.SetChunkTerminalPhase(ss, v1alpha1.ChunkPhaseSucceeded)
				return ss
			})
		} else {
			s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
				utils.SetChunkTerminalPhase(ss, v1alpha1.ChunkPhaseSucceeded)
				return ss
			})
		}
		return
	}

	f, err := os.CreateTemp("", "cidn-chunk-")
	if err != nil {
		// Another runner may have room for it.
		s.handleProcessErrorAndRetryable("TempFileError", fmt.Errorf("failed to create the file that holds the chunk: %w", err))
		return
	}
	defer func() {
		f.Close()
		os.Remove(f.Name())
	}()

	swmr := ioswmr.NewSWMR(chunkBuffer{f})

	g, gctx := errgroup.WithContext(ctx)
	// An upload that fails for good also ends a read the source holds up.
	context.AfterFunc(gctx, closeBody)
	sr := newReadCount(ctx, body, r.meter.counter(sourceHost, v1alpha1.RunnerHostSource))
	var readErr error
	g.Go(func() error {
		_, err := io.Copy(swmr, sr)
		if truncated {
			// The rest is never read, so do not hold the source through the uploads.
			closeBody()
		}
		if closeErr := swmr.Close(); err == nil {
			err = closeErr
		}
		readErr = err
		return err
	})

	etags := make([]string, len(chunk.Spec.Destination))
	drs := make([]*swmrCount, 0, len(chunk.Spec.Destination))

	for _, dest := range chunk.Spec.Destination {
		dest := dest
		if dest.Request.Method == "" {
			continue
		}
		dr := newSWMRCount(ctx, swmr)
		drs = append(drs, dr)
	}

	s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
		gsr = sr
		gdrs = drs
		return ss
	})

	if contentLength <= 0 {
		err = g.Wait()
		if err != nil {
			s.handleProcessError("ReadSourceError", err)
			return
		}
		g, gctx = errgroup.WithContext(ctx)
		contentLength = sr.Count()
	}

	for i, dest := range chunk.Spec.Destination {
		dest := dest
		if dest.Request.Method == "" {
			continue
		}
		i := i
		dr := drs[i]
		g.Go(func() error {
			var err error
			var etag string
			var retry bool
			waitTime := uploadRetryInterval

			for i := 0; i < 5; i++ {
				if i > 0 {
					stopWaiting := s.startWaiting()
					select {
					case <-time.After(waitTime):
					case <-gctx.Done():
					}
					stopWaiting()
					if gctx.Err() != nil {
						break
					}
					waitTime *= 2
				}
				etag, retry, err = r.destinationRequest(gctx, &dest, dr, contentLength)
				if err == nil {
					break
				}
				if !retry {
					return err
				}
			}
			if err != nil {
				return err
			}
			etags[i] = etag
			return nil
		})
	}

	err = g.Wait()
	if err != nil {
		typ := "DestinationRequestError"
		// The group keeps the first error, so this tells whether the source failed first.
		if err == readErr {
			typ = "ReadSourceError"
		}
		if retry, err := utils.IsNetworkError(err); !retry {
			s.handleProcessError(typ, err)
		} else {
			s.handleProcessErrorAndRetryable(typ, err)
		}
		return
	}

	if slices.Contains(etags, "") {
		err := fmt.Errorf("destinations failed to return ETag")
		s.handleProcessErrorAndRetryable("MissingETag", err)
		return
	}

	r.handleSha256AndFinalize(continues, chunk, s, swmr, etags, truncated)
}

// chunkBuffer is the file that holds a chunk between its download and its uploads.
// It keeps ioswmr from taking the file as an *os.File, which it syncs to disk
// after every write, once for every 32KiB downloaded: the file is read back
// through the same descriptor and removed when the chunk is done, so nothing of
// it has to outlast the runner.
type chunkBuffer struct {
	f *os.File
}

func (b chunkBuffer) Write(p []byte) (int, error) {
	return b.f.Write(p)
}

func (b chunkBuffer) ReadAt(p []byte, off int64) (int, error) {
	return b.f.ReadAt(p, off)
}

func (r *ChunkRunner) startProgressUpdater(ctx context.Context, cancel func(), s *state, gsr **readCount, gdrs *[]*swmrCount) func() {
	var (
		prevStatus     *v1alpha1.ChunkStatus
		lastUpdateTime = time.Now()
		// Read once: the goroutine below can outlive process, and tests change the variable.
		staleWindow = staleResetAfter
	)

	chunkFunc := func() {
		s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
			if *gsr != nil {
				updateProgress(&ss.Status, &ss.Spec, *gsr, *gdrs)
			}

			if reflect.DeepEqual(prevStatus, &ss.Status) {
				if s.waiting.Load() > 0 {
					return ss
				}
				since := time.Since(lastUpdateTime)
				if ended := s.waitEnded.Load(); ended != nil {
					since = min(since, time.Since(*ended))
				}
				if since <= staleWindow {
					return ss
				}

				chunk := ss.DeepCopy()
				chunk.Status.Phase = v1alpha1.ChunkPhasePending
				chunk.Status.HandlerName = ""
				_, err := r.client.TaskV1alpha1().Chunks().UpdateStatus(ctx, chunk, metav1.UpdateOptions{})
				if err != nil {
					klog.Infof("Failed to reset chunk status for chunk %s: %v", chunk.Name, err)
					return ss
				}
				klog.Infof("Reset chunk status %s", chunk.Name)
				cancel()
				return ss
			}

			chunk, err := r.client.TaskV1alpha1().Chunks().UpdateStatus(ctx, ss, metav1.UpdateOptions{})
			if err != nil {
				if apierrors.IsNotFound(err) {
					klog.Infof("Chunk %s not found: %v", ss.Name, err)
					cancel()
					return ss
				}
				if !apierrors.IsConflict(err) {
					klog.Infof("Failed to update chunk status for chunk %s: %v", ss.Name, err)
					return ss
				}

				chunk, err = r.client.TaskV1alpha1().Chunks().Get(ctx, ss.Name, metav1.GetOptions{})
				if err != nil {
					if apierrors.IsNotFound(err) {
						klog.Infof("Chunk %s not found: %v", ss.Name, err)
						cancel()
						return ss
					}
					klog.Infof("Failed to get chunk %s: %v", ss.Name, err)
					return ss
				}
				if chunk.Status.HandlerName != r.handlerName {
					klog.Infof("Chunk %s handler name changed: %v", ss.Name, err)
					cancel()
					return ss
				}

				chunk.Status = ss.Status

				chunk, err = r.client.TaskV1alpha1().Chunks().UpdateStatus(ctx, chunk, metav1.UpdateOptions{})
				if err != nil {
					if apierrors.IsNotFound(err) {
						klog.Infof("Chunk %s not found: %v", ss.Name, err)
						cancel()
						return ss
					}
					klog.Infof("Failed to update chunk status for chunk %s: %v", ss.Name, err)
					return ss
				}
			}

			prevStatus = chunk.Status.DeepCopy()
			lastUpdateTime = time.Now()
			return chunk
		})
	}

	dur := r.updateDuration
	ticker := time.NewTicker(dur)
	stop := make(chan struct{})
	go func() {
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				chunkFunc()
				dur = r.updateDuration + time.Duration(rand.Intn(100))*time.Millisecond
				ticker.Reset(dur)
			case <-s.flush:
				chunkFunc()
			case <-stop:
				chunkFunc()
				return
			case <-ctx.Done():
				return
			}
		}
	}()
	return func() { close(stop) }
}

func (r *ChunkRunner) handleSha256AndFinalize(continues <-chan struct{}, chunk *v1alpha1.Chunk, s *state, swmr ioswmr.SWMR, etags []string, truncated bool) {
	if chunk.Spec.Sha256PartialPreviousName == "" {
		s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
			ss.Status.Etags = etags
			utils.SetChunkTerminalPhase(ss, v1alpha1.ChunkPhaseSucceeded)
			return ss
		})
		return
	}
	if chunk.Spec.Sha256PartialPreviousName == "-" {
		expected := chunk.Spec.Sha256
		if truncated {
			// Spec.Sha256 covers the whole content; the last part checks it.
			expected = ""
		}
		sha256, sha256Partial, err := updateSha256(expected, nil, swmr.NewReader())
		if err != nil {
			s.handleProcessError("Sha256UpdateError", err)
			return
		}

		s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
			ss.Status.Sha256 = sha256
			ss.Status.Sha256Partial = sha256Partial
			ss.Status.Etags = etags
			utils.SetChunkTerminalPhase(ss, v1alpha1.ChunkPhaseSucceeded)
			return ss
		})
		return
	}

	stopWaiting := s.startWaiting()
	// The slot is given up here, and a controller counts it as free only once the
	// chunk reports all of its transfer done. With every slot taken that report
	// goes out now, not with the next progress update, or the controller assigns
	// the runner nothing until then. With another slot free the controller has one
	// to assign to already, and the report can wait.
	if sem := r.semFor(chunk); len(sem) >= cap(sem) {
		s.requestFlush()
	}
	<-continues
	r.waitForPartialChunk(s, swmr, etags)
	stopWaiting()
}

// partialWaitMaxInterval caps the backoff between polls of the previous chunk, so
// many waiting chunks do not flood the apiserver.
var partialWaitMaxInterval = 10 * time.Second

func (r *ChunkRunner) waitForPartialChunk(s *state, swmr ioswmr.SWMR, etags []string) {
	chunks := r.client.TaskV1alpha1().Chunks()
	var lastOwnershipCheck time.Time
	pollInterval := time.Second
	var lastPhase v1alpha1.ChunkPhase
	for {
		chunk := s.Get()
		if time.Since(lastOwnershipCheck) >= r.updateDuration {
			lastOwnershipCheck = time.Now()
			own, err := chunks.Get(context.Background(), chunk.Name, metav1.GetOptions{})
			if apierrors.IsNotFound(err) {
				klog.Infof("Chunk %s no longer exists, stop waiting", chunk.Name)
				return
			}
			if err != nil {
				time.Sleep(time.Second)
				continue
			}
			if own.Status.HandlerName != r.handlerName {
				klog.Infof("Chunk %s handler name changed", chunk.Name)
				return
			}
		}

		pchunk, err := chunks.Get(context.Background(), chunk.Spec.Sha256PartialPreviousName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				s.handleProcessError("GetPartialChunkError", err)
				return
			}
			time.Sleep(time.Second)
			continue
		}

		if pchunk.Status.Phase != v1alpha1.ChunkPhaseSucceeded {
			if pchunk.Status.Phase != lastPhase {
				lastPhase = pchunk.Status.Phase
				pollInterval = time.Second
				klog.Infof("Waiting for partial chunk %s (%s) to succeed for chunk %s", pchunk.Name, pchunk.Status.Phase, chunk.Name)
			}
			time.Sleep(min(pollInterval, partialWaitMaxInterval))
			pollInterval *= 2
			continue
		}
		if len(pchunk.Status.Sha256Partial) == 0 {
			err := fmt.Errorf("partial chunk %q has no sha256 partial data", chunk.Spec.Sha256PartialPreviousName)
			s.handleProcessError("MissingSha256PartialData", err)
			return
		}

		sha256, sha256Partial, err := updateSha256(chunk.Spec.Sha256, pchunk.Status.Sha256Partial, swmr.NewReader())
		if err != nil {
			s.handleProcessError("Sha256UpdateError", err)
			return
		}

		s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
			ss.Status.Sha256 = sha256
			ss.Status.Sha256Partial = sha256Partial
			ss.Status.Etags = etags
			utils.SetChunkTerminalPhase(ss, v1alpha1.ChunkPhaseSucceeded)
			return ss
		})

		klog.Infof("Chunk %s succeeded after waiting for partial chunk %s", chunk.Name, pchunk.Name)
		return
	}
}

func updateProgress(status *v1alpha1.ChunkStatus, spec *v1alpha1.ChunkSpec, sr *readCount, drs []*swmrCount) {
	var progress int64
	sourceProgress := sr.Count()

	progress += sourceProgress

	destinationProgresses := make([]int64, 0, len(spec.Destination))
	for _, dr := range drs {
		destinationProgress := dr.Count()
		progress += destinationProgress
		destinationProgresses = append(destinationProgresses, destinationProgress)
	}

	status.Progress = progress / int64(len(spec.Destination)+1)
	status.SourceProgress = sourceProgress
	status.DestinationProgresses = destinationProgresses
}

func updateSha256(sha256 string, sha256Partial []byte, reader io.Reader) (string, []byte, error) {
	hash := newSha256()

	if len(sha256Partial) > 0 {
		err := hash.UnmarshalBinary(sha256Partial)
		if err != nil {
			return "", nil, err
		}
	}

	if _, err := io.Copy(hash, reader); err != nil {
		return "", nil, err
	}

	if sha256 == "" {
		data, err := hash.MarshalBinary()
		if err != nil {
			return "", nil, err
		}
		return "", data, nil
	}
	gotSha256 := hex.EncodeToString(hash.Sum(nil))
	if sha256 != gotSha256 {
		return "", nil, fmt.Errorf("sha256 mismatch: expected %s, got %s", sha256, gotSha256)
	}

	return sha256, nil, nil
}

// semFor returns the semaphore that bounds the chunk's class.
func (r *ChunkRunner) semFor(chunk *v1alpha1.Chunk) chan struct{} {
	if r.lightSem != nil && schedule.IsLight(chunk) {
		return r.lightSem
	}
	return r.concurrencySem
}

type hashEncoding interface {
	encoding.BinaryMarshaler
	encoding.BinaryUnmarshaler
	hash.Hash
}

func newSha256() hashEncoding {
	return sha256.New().(hashEncoding)
}

type state struct {
	ss        *v1alpha1.Chunk
	mut       sync.Mutex
	waiting   atomic.Int32
	waitEnded atomic.Pointer[time.Time]
	// flush asks the progress updater to report the chunk now.
	flush chan struct{}
}

func newState(s *v1alpha1.Chunk) *state {
	return &state{
		ss:    s.DeepCopy(),
		flush: make(chan struct{}, 1),
	}
}

// requestFlush has the chunk's progress reported now instead of with the next
// update. It does not wait for the report.
func (s *state) requestFlush() {
	select {
	case s.flush <- struct{}{}:
	default:
	}
}

func (s *state) Update(fun func(ss *v1alpha1.Chunk) *v1alpha1.Chunk) {
	s.mut.Lock()
	defer s.mut.Unlock()

	status := fun(s.ss.DeepCopy())
	s.ss = status.DeepCopy()
}

func (s *state) Get() *v1alpha1.Chunk {
	s.mut.Lock()
	defer s.mut.Unlock()

	return s.ss.DeepCopy()
}

// startWaiting holds off the stale reset until a full window after the returned func is called.
func (s *state) startWaiting() (stop func()) {
	s.waiting.Add(1)
	return func() {
		// Stored before the count drops, since the stale check reads the count first.
		now := time.Now()
		s.waitEnded.Store(&now)
		s.waiting.Add(-1)
	}
}

func handleProcessError(chunk *v1alpha1.Chunk, typ string, err error) {
	if typ == "" {
		typ = "UnknownError"
	}
	chunk.Status.Retryable = false
	utils.SetChunkTerminalPhase(chunk, v1alpha1.ChunkPhaseFailed)
	chunk.Status.Conditions = v1alpha1.AppendConditions(chunk.Status.Conditions, v1alpha1.Condition{
		Type:    typ,
		Message: err.Error(),
	})
}

func (s *state) handleProcessError(typ string, err error) {
	s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
		handleProcessError(ss, typ, err)
		return ss
	})
}

func (s *state) handleProcessErrorAndRetryable(typ string, err error) {
	s.Update(func(ss *v1alpha1.Chunk) *v1alpha1.Chunk {
		handleProcessError(ss, typ, err)
		if ss.Status.Retry < ss.Spec.MaximumRetry {
			ss.Status.Retryable = true
		}
		return ss
	})
}
