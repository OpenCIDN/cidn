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

package webui

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"net/http"
	"sync"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	informers "github.com/OpenCIDN/cidn/pkg/informers/externalversions/task/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

//go:embed html/*
var embedFS embed.FS

// Options configures the WebUI handler.
type Options struct {
	// UpdateInterval is how often coalesced changes are pushed to clients.
	UpdateInterval time.Duration
	// IdleTimeout is how long the informers keep running after the last client left.
	// Zero stops them immediately; a negative value keeps them running forever.
	IdleTimeout time.Duration
}

// NewHandler returns an http.Handler serving the WebUI and its API.
//
// Blob and Chunk informers are started when the first client connects and stopped
// IdleTimeout after the last one leaves, so an unused WebUI holds no cache and no watch.
func NewHandler(client versioned.Interface, opts Options) http.Handler {
	return newHub(client, opts).handler()
}

func newHub(client versioned.Interface, opts Options) *hub {
	if opts.UpdateInterval <= 0 {
		opts.UpdateInterval = time.Second
	}
	return &hub{client: client, opts: opts}
}

func (h *hub) handler() http.Handler {
	subFS, err := fs.Sub(embedFS, "html")
	if err != nil {
		panic(fmt.Errorf("failed to get sub filesystem: %v", err))
	}

	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.FS(subFS)))
	mux.HandleFunc("GET /api/events", h.serveEvents)
	// The group name is a query parameter: names often hold slashes, and a proxy may
	// decode an escaped slash in the path, which then no longer matches a route.
	mux.HandleFunc("GET /api/group", h.serveGroup)
	mux.HandleFunc("GET /api/entry", h.serveEntry)
	return mux
}

// hub owns the lifecycle of the informers and the Store they feed.
type hub struct {
	client versioned.Interface
	opts   Options

	mu        sync.Mutex
	refs      int
	run       *run
	idleTimer *time.Timer
}

// run is one start of the informers.
type run struct {
	store  *Store
	synced chan struct{}
	cancel context.CancelFunc
}

// acquire returns the running informers, starting them if needed.
// Every acquire must be followed by a release.
func (h *hub) acquire() *run {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.refs++
	if h.idleTimer != nil {
		h.idleTimer.Stop()
		h.idleTimer = nil
	}
	if h.run == nil {
		h.run = h.start()
	}
	return h.run
}

func (h *hub) release() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.refs--
	if h.refs > 0 || h.run == nil || h.opts.IdleTimeout < 0 {
		return
	}
	if h.opts.IdleTimeout == 0 {
		h.stopLocked(h.run)
		return
	}
	r := h.run
	h.idleTimer = time.AfterFunc(h.opts.IdleTimeout, func() {
		h.mu.Lock()
		defer h.mu.Unlock()
		h.stopLocked(r)
	})
}

// stopLocked stops r if it is still current and unused. h.mu must be held.
func (h *hub) stopLocked(r *run) {
	if h.refs == 0 && h.run == r {
		klog.V(2).Info("No WebUI clients left, stopping informers")
		r.cancel()
		h.run = nil
		// The fired timer's closure references r; drop it so the Store can be collected.
		h.idleTimer = nil
	}
}

// start runs Blob and Chunk informers feeding a new Store. h.mu must be held.
func (h *hub) start() *run {
	klog.V(2).Info("Starting WebUI informers")
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{
		store:  NewStore(),
		synced: make(chan struct{}),
		cancel: cancel,
	}

	blobInformer := informers.NewBlobInformer(h.client, 0, cache.Indexers{})
	_ = blobInformer.SetTransform(trimBlob)
	blobsStored, _ := blobInformer.AddEventHandler(storeHandler(r.store, func(obj any) (string, *Entry, bool) {
		blob, ok := obj.(*v1alpha1.Blob)
		if !ok {
			return "", nil, false
		}
		return blobID(blob.Name), blobToEntry(blob), true
	}, nil))

	chunkInformer := informers.NewChunkInformer(h.client, 0, cache.Indexers{})
	_ = chunkInformer.SetTransform(trimChunk)
	chunksStored, _ := chunkInformer.AddEventHandler(storeHandler(r.store, func(obj any) (string, *Entry, bool) {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if !ok {
			return "", nil, false
		}
		return chunkID(chunk.Name), chunkToEntry(chunk), true
	}, func(obj any, deleted bool) {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if !ok {
			return
		}
		if deleted {
			r.store.ObserveChunk(chunk.Name, nil)
			return
		}
		st := chunkStateOf(chunk)
		r.store.ObserveChunk(chunk.Name, &st)
	}))

	// The runners view reads the Runner objects. They are not waited for: an
	// apiserver older than the Runner resource leaves the view to chunk throughput.
	runnerInformer := informers.NewRunnerInformer(h.client, 0, cache.Indexers{})
	_, _ = runnerInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj any) {
			if runner, ok := obj.(*v1alpha1.Runner); ok {
				r.store.ObserveRunner(runner.Name, runner)
			}
		},
		UpdateFunc: func(_, newObj any) {
			if runner, ok := newObj.(*v1alpha1.Runner); ok {
				r.store.ObserveRunner(runner.Name, runner)
			}
		},
		DeleteFunc: func(obj any) {
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			if runner, ok := obj.(*v1alpha1.Runner); ok {
				r.store.ObserveRunner(runner.Name, nil)
			}
		},
	})

	go blobInformer.RunWithContext(ctx)
	go chunkInformer.RunWithContext(ctx)
	go runnerInformer.RunWithContext(ctx)
	go func() {
		// Synced once the handlers have put what was listed in the Store, which is
		// after the informers have it in their caches: a client served between the
		// two would get a snapshot with part of it, or none.
		if cache.WaitForCacheSync(ctx.Done(), blobsStored.HasSynced, chunksStored.HasSynced) {
			close(r.synced)
		}
	}()
	go func() {
		ticker := time.NewTicker(h.opts.UpdateInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				r.store.Flush()
			}
		}
	}()
	return r
}

// storeHandler mirrors informer events into the Store.
// convert returns the entry id and the entry, or a nil entry if the object is not shown.
// observe, if set, sees every object, shown or not.
func storeHandler(store *Store, convert func(obj any) (string, *Entry, bool), observe func(obj any, deleted bool)) cache.ResourceEventHandler {
	upsert := func(obj any) {
		if observe != nil {
			observe(obj, false)
		}
		id, e, ok := convert(obj)
		if !ok {
			return
		}
		if e == nil {
			store.Delete(id)
			return
		}
		store.Upsert(e)
	}
	return cache.ResourceEventHandlerFuncs{
		AddFunc: upsert,
		UpdateFunc: func(_, newObj any) {
			upsert(newObj)
		},
		DeleteFunc: func(obj any) {
			if tombstone, ok := obj.(cache.DeletedFinalStateUnknown); ok {
				obj = tombstone.Obj
			}
			if observe != nil {
				observe(obj, true)
			}
			if id, _, ok := convert(obj); ok {
				store.Delete(id)
			}
		},
	}
}

// trimMeta keeps only the metadata the WebUI reads.
func trimMeta(m *metav1.ObjectMeta) (metav1.ObjectMeta, bool) {
	out := metav1.ObjectMeta{
		Name:              m.Name,
		Namespace:         m.Namespace,
		UID:               m.UID,
		ResourceVersion:   m.ResourceVersion,
		CreationTimestamp: m.CreationTimestamp,
	}
	if blob, ok := m.Annotations[blobNameAnnotation]; ok {
		out.Annotations = map[string]string{blobNameAnnotation: blob}
	}
	if m.Annotations[v1alpha1.WebuiDisplayNameAnnotation] == "" {
		return out, false
	}
	if out.Annotations == nil {
		out.Annotations = map[string]string{}
	}
	for _, key := range []string{
		v1alpha1.WebuiDisplayNameAnnotation,
		v1alpha1.WebuiGroupAnnotation,
		v1alpha1.WebuiGroupIgnoreSizeAnnotation,
		v1alpha1.WebuiTagAnnotation,
		v1alpha1.ReleaseTTLAnnotation,
	} {
		if v, ok := m.Annotations[key]; ok {
			out.Annotations[key] = v
		}
	}
	return out, true
}

// trimBlob strips a Blob down to the fields the WebUI reads before it enters the informer cache.
func trimBlob(obj any) (any, error) {
	blob, ok := obj.(*v1alpha1.Blob)
	if !ok {
		return obj, nil
	}
	meta, shown := trimMeta(&blob.ObjectMeta)
	out := &v1alpha1.Blob{ObjectMeta: meta}
	if !shown {
		return out, nil
	}
	out.Spec.ChunksNumber = blob.Spec.ChunksNumber
	out.Spec.Priority = blob.Spec.Priority
	out.Spec.MaximumRetry = blob.Spec.MaximumRetry
	if len(blob.Spec.Source) > 0 {
		// Keep only the host: URLs may carry tokens and are long.
		out.Spec.Source = make([]v1alpha1.BlobSource, len(blob.Spec.Source))
		for i, src := range blob.Spec.Source {
			out.Spec.Source[i].URL = sourceHost(src.URL)
		}
	}
	out.Status = v1alpha1.BlobStatus{
		HandlerName:     blob.Status.HandlerName,
		Retry:           blob.Status.Retry,
		CompletionTime:  blob.Status.CompletionTime,
		Phase:           blob.Status.Phase,
		Total:           blob.Status.Total,
		Progress:        blob.Status.Progress,
		PendingChunks:   blob.Status.PendingChunks,
		RunningChunks:   blob.Status.RunningChunks,
		SucceededChunks: blob.Status.SucceededChunks,
		FailedChunks:    blob.Status.FailedChunks,
		Conditions:      blob.Status.Conditions,
	}
	return out, nil
}

// trimChunk strips a Chunk down to the fields the WebUI reads before it enters the informer cache.
func trimChunk(obj any) (any, error) {
	chunk, ok := obj.(*v1alpha1.Chunk)
	if !ok {
		return obj, nil
	}
	meta, shown := trimMeta(&chunk.ObjectMeta)
	out := &v1alpha1.Chunk{ObjectMeta: meta}
	// Runner load and throughput and source status codes are tracked for every chunk.
	// Of the destinations only their number is kept: a chunk without one is light.
	if n := len(chunk.Spec.Destination); n > 0 {
		out.Spec.Destination = make([]v1alpha1.ChunkHTTP, n)
	}
	out.Status.HandlerName = chunk.Status.HandlerName
	out.Status.Phase = chunk.Status.Phase
	out.Status.Progress = chunk.Status.Progress
	if chunk.Status.SourceResponse != nil {
		out.Status.SourceResponse = &v1alpha1.ChunkHTTPResponse{StatusCode: chunk.Status.SourceResponse.StatusCode}
	}
	if !shown {
		return out, nil
	}
	out.Spec.Total = chunk.Spec.Total
	out.Spec.Priority = chunk.Spec.Priority
	out.Spec.MaximumRetry = chunk.Spec.MaximumRetry
	// Keep only the host: URLs may carry tokens and are long.
	out.Spec.Source.Request.URL = sourceHost(chunk.Spec.Source.Request.URL)
	out.Spec.Source.Request.Method = chunk.Spec.Source.Request.Method
	out.Status.Retry = chunk.Status.Retry
	out.Status.CompletionTime = chunk.Status.CompletionTime
	out.Status.Retryable = chunk.Status.Retryable
	out.Status.Conditions = chunk.Status.Conditions
	out.Status.Skipped = chunk.Status.Skipped
	if chunk.Status.Skipped && out.Status.SourceResponse != nil {
		// A skipped chunk is sized by the response it skipped on.
		if n, ok := chunk.Status.SourceResponse.Headers["content-length"]; ok {
			out.Status.SourceResponse.Headers = map[string]string{"content-length": n}
		}
	}
	return out, nil
}
