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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	informers "github.com/OpenCIDN/cidn/pkg/informers/externalversions/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/internal/utils"
	"github.com/aws/aws-sdk-go/service/s3"
	"github.com/wzshiming/sss"
	"golang.org/x/sync/errgroup"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/util/retry"
	"k8s.io/client-go/util/workqueue"
	"k8s.io/klog/v2"
)

type BlobFromChunkController struct {
	handlerName       string
	s3                map[string]*sss.SSS
	client            versioned.Interface
	blobInformer      informers.BlobInformer
	chunkInformer     informers.ChunkInformer
	multipartInformer informers.MultipartInformer
	workqueue         workqueue.TypedDelayingInterface[string]
	concurrency       int

	// Reverifying reads a whole object back, so it runs off the workers, which would stall every other blob.
	verifyMut sync.Mutex
	verifies  map[types.UID]*sha256Verify
	verifySem chan struct{}
}

// sha256Verify is one blob's reverification running in the background.
type sha256Verify struct {
	done bool
	err  error
}

func NewBlobFromChunkController(
	handlerName string,
	s3 map[string]*sss.SSS,
	client versioned.Interface,
	sharedInformerFactory externalversions.SharedInformerFactory,
) *BlobFromChunkController {
	c := &BlobFromChunkController{
		handlerName:       handlerName,
		s3:                s3,
		blobInformer:      sharedInformerFactory.Task().V1alpha1().Blobs(),
		chunkInformer:     sharedInformerFactory.Task().V1alpha1().Chunks(),
		multipartInformer: sharedInformerFactory.Task().V1alpha1().Multiparts(),
		client:            client,
		workqueue:         workqueue.NewTypedDelayingQueue[string](),
		concurrency:       5,
		verifies:          map[types.UID]*sha256Verify{},
		verifySem:         make(chan struct{}, 5),
	}

	c.blobInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			blob := obj.(*v1alpha1.Blob)
			c.workqueue.AddAfter(blob.Name, 10*time.Second)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			blob := newObj.(*v1alpha1.Blob)
			// A skipHead blob's first chunk may have ended before its total was known.
			if blob.Spec.SkipHead && oldObj.(*v1alpha1.Blob).Status.Total == 0 && blob.Status.Total != 0 {
				c.workqueue.Add(blob.Name)
				return
			}
			c.workqueue.AddAfter(blob.Name, 10*time.Second)
		},
	})

	c.chunkInformer.Informer().AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc: func(obj interface{}) {
			chunk := obj.(*v1alpha1.Chunk)
			blobName := chunk.Annotations[BlobNameAnnotationKey]
			if blobName == "" {
				return
			}
			c.workqueue.Add(blobName)
		},
		UpdateFunc: func(oldObj, newObj interface{}) {
			chunk := newObj.(*v1alpha1.Chunk)
			blobName := chunk.Annotations[BlobNameAnnotationKey]
			if blobName == "" {
				return
			}
			c.workqueue.Add(blobName)
		},
	})

	return c
}

func (c *BlobFromChunkController) Start(ctx context.Context) error {
	for i := 0; i < c.concurrency; i++ {
		go c.runWorker(ctx)
	}
	return nil
}

func (c *BlobFromChunkController) runWorker(ctx context.Context) {
	for c.processNextItem(ctx) {
	}
}

func (c *BlobFromChunkController) processNextItem(ctx context.Context) bool {
	key, quit := c.workqueue.Get()
	if quit {
		return false
	}
	defer c.workqueue.Done(key)

	c.handler(ctx, key)

	return true
}

func (c *BlobFromChunkController) handler(ctx context.Context, name string) {
	blob, err := c.blobInformer.Lister().Get(name)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to get blob '%s': %v", name, err)
			return
		}
		blob, err = c.client.TaskV1alpha1().Blobs().Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return
			}
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to get blob '%s' from API server: %v", name, err)
			return
		}
	}

	if blob.Status.HandlerName != c.handlerName {
		return
	}

	if blob.Status.Phase == v1alpha1.BlobPhaseSucceeded || blob.Status.Phase == v1alpha1.BlobPhaseFailed {
		return
	}

	blob = blob.DeepCopy()

	if blob.Spec.SkipHead {
		err = c.fromFirstChunk(ctx, blob)
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to update blob status for blob %s: %v", blob.Name, err)
			return
		}

		blobStatus := blob.Status
		_, err = utils.UpdateResourceStatusWithRetry(ctx, c.client.TaskV1alpha1().Blobs(), blob, func(blob *v1alpha1.Blob) *v1alpha1.Blob {
			blob.Status = blobStatus
			return blob
		})
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to update blob status: %v", err)
			return
		}

		c.workqueue.AddAfter(name, 10*time.Second)
		return
	}

	if blob.Spec.ChunksNumber == 1 {
		err = c.fromOneChunk(ctx, blob)
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to update blob status for blob %s: %v", blob.Name, err)
			return
		}

		blobStatus := blob.Status
		_, err = utils.UpdateResourceStatusWithRetry(ctx, c.client.TaskV1alpha1().Blobs(), blob, func(blob *v1alpha1.Blob) *v1alpha1.Blob {
			blob.Status = blobStatus
			return blob
		})
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to update blob status: %v", err)
			return
		}

		c.workqueue.AddAfter(name, 10*time.Second)
		return
	}

	if blob.Status.Total == 0 {
		err = c.fromHeadChunk(ctx, blob)
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to update blob status for blob %s: %v", blob.Name, err)
			return
		}

		blobStatus := blob.Status
		_, err = utils.UpdateResourceStatusWithRetry(ctx, c.client.TaskV1alpha1().Blobs(), blob, func(blob *v1alpha1.Blob) *v1alpha1.Blob {
			blob.Status = blobStatus
			return blob
		})
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			return
		}

		c.workqueue.AddAfter(name, 10*time.Second)
		return
	}

	if blob.Spec.ChunksNumber == 0 {
		c.workqueue.AddAfter(name, 10*time.Second)
		return
	}

	if blob.Status.AcceptRanges {
		err = c.fromChunks(ctx, blob)
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to update blob status for blob %s: %v", blob.Name, err)
			return
		}

		blobStatus := blob.Status
		_, err = utils.UpdateResourceStatusWithRetry(ctx, c.client.TaskV1alpha1().Blobs(), blob, func(blob *v1alpha1.Blob) *v1alpha1.Blob {
			blob.Status = blobStatus
			return blob
		})
		if err != nil {
			c.workqueue.AddAfter(name, 5*time.Second)
			klog.Errorf("failed to update blob status: %v", err)
			return
		}

		c.workqueue.AddAfter(name, 10*time.Second)
		return
	}

	err = c.fromOneChunk(ctx, blob)
	if err != nil {
		c.workqueue.AddAfter(name, 5*time.Second)
		klog.Errorf("failed to update blob status for blob %s: %v", blob.Name, err)
		return
	}

	blobStatus := blob.Status
	_, err = utils.UpdateResourceStatusWithRetry(ctx, c.client.TaskV1alpha1().Blobs(), blob, func(blob *v1alpha1.Blob) *v1alpha1.Blob {
		blob.Status = blobStatus
		return blob
	})
	if err != nil {
		c.workqueue.AddAfter(name, 5*time.Second)
		klog.Errorf("failed to update blob status: %v", err)
		return
	}

	c.workqueue.AddAfter(name, 10*time.Second)
}

func (c *BlobFromChunkController) fromHeadChunk(ctx context.Context, blob *v1alpha1.Blob) error {
	chunkName := buildHeadChunkName(blob.Name, 0)
	chunk, err := c.chunkInformer.Lister().Get(chunkName)
	if err != nil {
		return fmt.Errorf("failed to get chunk: %w", err)
	}

	switch chunk.Status.Phase {
	case v1alpha1.ChunkPhaseSucceeded:
		if chunk.Status.SourceResponse == nil {
			return fmt.Errorf("chunk %s succeeded but has no source response", chunkName)
		}

		total, acceptRanges := v1alpha1.ParseResponseHeaders(chunk.Status.SourceResponse.Headers, blob.Spec.ForceAcceptRanges)
		blob.Status.Total = total
		if total > 0 {
			blob.Status.AcceptRanges = acceptRanges
		}
		blob.Status.Phase = v1alpha1.BlobPhaseRunning
	case v1alpha1.ChunkPhaseFailed:
		blob.Status.Retry = chunk.Status.Retry
		if chunk.Status.Retryable {
			blob.Status.Phase = v1alpha1.BlobPhaseRunning
		} else {
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
			blob.Status.Conditions = v1alpha1.AppendConditions(blob.Status.Conditions, chunk.Status.Conditions...)
		}
	}
	return nil
}

// fromFirstChunk follows a skipHead blob through its first chunk, the provider of part 1.
func (c *BlobFromChunkController) fromFirstChunk(ctx context.Context, blob *v1alpha1.Blob) error {
	chunk, err := c.chunkInformer.Lister().Get(buildFirstChunkName(blob.Name))
	if apierrors.IsNotFound(err) && blob.Status.Total != 0 {
		// Like any part's chunk, the first chunk goes once the next part is recorded.
		return c.fromChunks(ctx, blob)
	}
	if err != nil {
		return fmt.Errorf("failed to get chunk: %w", err)
	}

	if chunk.Status.Phase == v1alpha1.ChunkPhaseFailed {
		blob.Status.Retry = chunk.Status.Retry
		if !chunk.Status.Retryable {
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
			blob.Status.Conditions = v1alpha1.AppendConditions(blob.Status.Conditions, chunk.Status.Conditions...)
			blob.Status.RunningChunks = 0
			blob.Status.PendingChunks = 0
			c.deleteChunksInNonFinalStates(ctx, blob)
			c.abortUnusedMultipart(ctx, blob)
			return nil
		}
	}

	if blob.Status.Total == 0 {
		// Writing the total lays the blob out, so its parts wait for the next pass.
		if resp := chunk.Status.SourceResponse; resp != nil && resp.StatusCode == http.StatusOK {
			blob.Status.Total, blob.Status.AcceptRanges = v1alpha1.ParseResponseHeaders(resp.Headers, chunk.Spec.FirstPart.ForceAcceptRanges)
		}
		blob.Status.Phase = v1alpha1.BlobPhaseRunning
		return nil
	}

	if chunk.Status.Phase == v1alpha1.ChunkPhaseSucceeded {
		took := chunk.Status.SourceProgress
		if blob.Status.Total < 0 && chunk.Status.SourceResponse != nil {
			// The total came from an earlier attempt; the runner laid this one out by its own response.
			blob.Status.Total, _ = v1alpha1.ParseResponseHeaders(chunk.Status.SourceResponse.Headers, false)
		}
		// Part 1 of more than one is a whole chunk of the layout, otherwise the whole content.
		want := blob.Status.Total
		if blob.Spec.ChunksNumber > 1 {
			want = blob.Spec.ChunkSize
		}
		switch {
		case len(chunk.Status.Etags) == 0:
			// Skipped: every destination already holds the content.
			blob.Status.PendingChunks, blob.Status.RunningChunks, blob.Status.FailedChunks = 0, 0, 0
			blob.Status.SucceededChunks = blob.Spec.ChunksNumber
			blob.Status.Progress = blob.Status.Total
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseSucceeded)
			return nil
		case blob.Status.Total < 0:
			// Empty content keeps its total unknown, as without skipHead.
			if took > 0 {
				blob.Status.Total = took
			}
		case took != want:
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
			blob.Status.Conditions = v1alpha1.AppendConditions(blob.Status.Conditions, v1alpha1.Condition{
				Type:    "FirstPartSizeMismatch",
				Message: fmt.Sprintf("first chunk took %d bytes, but the first part of the layout is %d bytes", took, want),
			})
			blob.Status.RunningChunks = 0
			blob.Status.PendingChunks = 0
			c.deleteChunksInNonFinalStates(ctx, blob)
			return nil
		}
	}

	return c.fromChunks(ctx, blob)
}

// abortUnusedMultipart aborts the blob's upload unless one of its parts is recorded.
func (c *BlobFromChunkController) abortUnusedMultipart(ctx context.Context, blob *v1alpha1.Blob) {
	mp, err := c.multipartInformer.Lister().Get(blob.Name)
	if err == nil && slices.ContainsFunc(mp.UploadEtags, func(e v1alpha1.UploadEtags) bool { return len(e.Etags) != 0 }) {
		return
	}
	if err := cleanupMultipart(ctx, c.client, c.s3, blob); err != nil {
		klog.Errorf("failed to abort multipart for blob %s: %v", blob.Name, err)
	}
}

func (c *BlobFromChunkController) fromOneChunk(ctx context.Context, blob *v1alpha1.Blob) error {
	chunkName := buildFullChunkName(blob.Name)
	chunk, err := c.chunkInformer.Lister().Get(chunkName)
	if err != nil {
		return fmt.Errorf("failed to get chunk: %w", err)
	}

	switch chunk.Status.Phase {
	case v1alpha1.ChunkPhaseSucceeded:
		blob.Status.PendingChunks = 0
		blob.Status.RunningChunks = 0
		blob.Status.SucceededChunks = 1
		blob.Status.FailedChunks = 0
		done, err := c.verifySha256InBackground(ctx, blob)
		if !done {
			blob.Status.Phase = v1alpha1.BlobPhaseRunning
			blob.Status.Progress = chunk.Status.Progress
		} else if err != nil {
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
			blob.Status.Conditions = v1alpha1.AppendConditions(blob.Status.Conditions, v1alpha1.Condition{
				Type:    "Sha256Verification",
				Message: err.Error(),
			})
		} else {
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseSucceeded)
			blob.Status.Progress = chunk.Status.Progress
		}
	case v1alpha1.ChunkPhaseFailed:
		blob.Status.PendingChunks = 0
		blob.Status.RunningChunks = 0
		blob.Status.SucceededChunks = 0
		blob.Status.FailedChunks = 1
		blob.Status.Retry = chunk.Status.Retry
		if chunk.Status.Retryable {
			blob.Status.Phase = v1alpha1.BlobPhaseRunning
			blob.Status.Progress = chunk.Status.Progress
		} else {
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
			blob.Status.Conditions = v1alpha1.AppendConditions(blob.Status.Conditions, chunk.Status.Conditions...)
		}
	case v1alpha1.ChunkPhaseRunning, v1alpha1.ChunkPhaseUnknown:
		blob.Status.PendingChunks = 0
		blob.Status.RunningChunks = 1
		blob.Status.SucceededChunks = 0
		blob.Status.FailedChunks = 0
		blob.Status.Phase = v1alpha1.BlobPhaseRunning
		blob.Status.Progress = chunk.Status.Progress
	case v1alpha1.ChunkPhasePending:
		blob.Status.PendingChunks = 1
		blob.Status.RunningChunks = 0
		blob.Status.SucceededChunks = 0
		blob.Status.FailedChunks = 0
		blob.Status.Phase = v1alpha1.BlobPhaseRunning
		blob.Status.Progress = chunk.Status.Progress
	}

	if blob.Status.Total <= 0 {
		resp := chunk.Status.SourceResponse
		if resp != nil && resp.StatusCode == 200 {
			if total, _ := v1alpha1.ParseResponseHeaders(resp.Headers, false); total > 0 {
				blob.Status.Total = total
			}
		}
	}
	return nil
}

func (c *BlobFromChunkController) fromChunks(ctx context.Context, blob *v1alpha1.Blob) error {
	mp, err := c.multipartInformer.Lister().Get(blob.Name)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to get multipart: %w", err)
		}
		mp, err = c.client.TaskV1alpha1().Multiparts().Get(ctx, blob.Name, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return fmt.Errorf("multipart %s not found", blob.Name)
			}
			return fmt.Errorf("failed to get multipart from API server: %w", err)
		}
	}

	mp = mp.DeepCopy()

	chunks, err := chunkLister(c.chunkInformer.Informer().GetIndexer()).List(
		labels.Everything(),
		labels.SelectorFromSet(labels.Set{
			BlobNameAnnotationKey: blob.Name,
		}))
	if err != nil {
		return fmt.Errorf("failed to list chunks: %w", err)
	}

	var updateEtag bool
	var succeededCount, failedCount, pendingCount, runningCount int64
	var progress int64

	// A skipHead blob's multipart holds part 1 only until the blob is laid out.
	if missing := blob.Spec.ChunksNumber - int64(len(mp.UploadEtags)); missing > 0 {
		mp.UploadEtags = append(mp.UploadEtags, make([]v1alpha1.UploadEtags, missing)...)
		updateEtag = true
	}

	for _, chunk := range chunks {
		switch chunk.Status.Phase {
		case v1alpha1.ChunkPhaseSucceeded:
			if chunk.Spec.ChunkIndex != 0 {
				index := chunk.Spec.ChunkIndex - 1
				if mp.UploadEtags[index].Size == 0 {
					mp.UploadEtags[index] = v1alpha1.UploadEtags{
						Size:  partSize(chunk),
						Etags: chunk.Status.Etags,
					}
					updateEtag = true
				}
			}
			continue

		case v1alpha1.ChunkPhaseFailed:
			failedCount++
		case v1alpha1.ChunkPhasePending:
			pendingCount++
		case v1alpha1.ChunkPhaseRunning:
			runningCount++
		}

		progress += chunk.Status.Progress
	}

	updateEtagFunc := func() {
		if err := c.updateUploadEtags(ctx, mp); err != nil {
			klog.Errorf("Failed to update multipart %s: %v", mp.Name, err)
		}
	}

	for _, e := range mp.UploadEtags {
		if len(e.Etags) != 0 {
			succeededCount++
			progress += e.Size
		}
	}

	blob.Status.Progress = progress
	blob.Status.PendingChunks = pendingCount
	blob.Status.RunningChunks = runningCount
	blob.Status.SucceededChunks = succeededCount
	blob.Status.FailedChunks = failedCount

	if failedCount != 0 {
		for _, chunk := range chunks {
			if chunk.Status.Phase != v1alpha1.ChunkPhaseFailed {
				continue
			}
			if chunk.Status.Retryable {
				continue
			}
			blob.Status.Retry = chunk.Status.Retry
			utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
			for _, chunk := range chunks {
				if chunk.Status.Phase == v1alpha1.ChunkPhaseFailed {
					blob.Status.Conditions = v1alpha1.AppendConditions(blob.Status.Conditions, chunk.Status.Conditions...)
				}
			}
			blob.Status.RunningChunks = 0
			blob.Status.PendingChunks = 0
			c.deleteChunksInNonFinalStates(ctx, blob)
			return nil
		}
		blob.Status.Phase = v1alpha1.BlobPhaseRunning
		if updateEtag {
			updateEtagFunc()
		}
		return nil
	}

	if blob.Spec.ChunksNumber != succeededCount {
		blob.Status.Phase = v1alpha1.BlobPhaseRunning
		if updateEtag {
			updateEtagFunc()
		}
		return nil
	}

	if len(mp.UploadIDs) == 0 {
		utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
		blob.Status.Conditions = append(blob.Status.Conditions, v1alpha1.Condition{
			Type:    "MultipartIncomplete",
			Message: "all chunks succeeded but multipart upload IDs are missing",
		})
		blob.Status.RunningChunks = 0
		blob.Status.PendingChunks = 0
		return nil
	}

	// Only empty content reaches this point with its total still unknown.
	total := max(blob.Status.Total, 0)

	if blob.Status.Progress != total {
		utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
		blob.Status.Conditions = append(blob.Status.Conditions, v1alpha1.Condition{
			Type:    "BlobSizeMismatch",
			Message: fmt.Sprintf("total size of all chunks (%d) does not match expected total (%d)", blob.Status.Progress, total),
		})
		blob.Status.RunningChunks = 0
		blob.Status.PendingChunks = 0
		return nil
	}

	var totalSize int64
	for _, etag := range mp.UploadEtags {
		totalSize += etag.Size
	}
	if totalSize != total {
		utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
		blob.Status.Conditions = append(blob.Status.Conditions, v1alpha1.Condition{
			Type:    "UploadSizeMismatch",
			Message: fmt.Sprintf("total size of uploaded parts (%d) does not match expected total (%d)", totalSize, total),
		})
		blob.Status.RunningChunks = 0
		blob.Status.PendingChunks = 0
		c.deleteChunksInNonFinalStates(ctx, blob)
		return nil
	}

	// The commit takes an upload ID per destination and, from every part, an etag per destination.
	if len(mp.UploadIDs) < len(blob.Spec.Destination) || slices.ContainsFunc(mp.UploadEtags, func(e v1alpha1.UploadEtags) bool {
		return len(e.Etags) < len(blob.Spec.Destination)
	}) {
		utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
		blob.Status.Conditions = append(blob.Status.Conditions, v1alpha1.Condition{
			Type:    "MultipartIncomplete",
			Message: "all chunks succeeded but the multipart lacks an upload ID or a part's etag for some destination",
		})
		blob.Status.RunningChunks = 0
		blob.Status.PendingChunks = 0
		c.deleteChunksInNonFinalStates(ctx, blob)
		return nil
	}

	if c.verifyStarted(blob) {
		// The commit is done; the cache may not show its record yet.
		return c.finishSha256(ctx, blob)
	}

	g, _ := errgroup.WithContext(ctx)
	for i, dst := range blob.Spec.Destination {
		uploadID := mp.UploadIDs[i]
		if uploadID == "" {
			continue
		}
		dst := dst
		parts := make([]*s3.Part, 0, len(mp.UploadEtags))
		for j, s := range mp.UploadEtags {
			partNumber := int64(j + 1)
			parts = append(parts, &s3.Part{
				ETag:       &s.Etags[i],
				PartNumber: &partNumber,
				Size:       &s.Size,
			})
		}

		s3 := c.s3[dst.Name]
		if s3 == nil {
			return fmt.Errorf("s3 client for destination %q not found", dst.Name)
		}

		mp := s3.GetMultipartWithUploadID(dst.Path, uploadID)
		mp.SetParts(parts)

		g.Go(func() error {
			return mp.Commit(ctx)
		})
	}
	err = g.Wait()

	if err != nil {
		utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
		blob.Status.Conditions = append(blob.Status.Conditions, v1alpha1.Condition{
			Type:    "MultipartCommit",
			Message: err.Error(),
		})
		blob.Status.RunningChunks = 0
		blob.Status.PendingChunks = 0
		c.deleteChunksInNonFinalStates(ctx, blob)
		return nil
	}

	// The record stays with every part and no upload ID, so no later pass opens or commits an upload again.
	for i := range mp.UploadIDs {
		mp.UploadIDs[i] = ""
	}
	err = retry.RetryOnConflict(retry.DefaultRetry, func() error {
		_, err := c.client.TaskV1alpha1().Multiparts().Update(ctx, mp, metav1.UpdateOptions{})
		if apierrors.IsConflict(err) {
			latest, getErr := c.client.TaskV1alpha1().Multiparts().Get(ctx, mp.Name, metav1.GetOptions{})
			if getErr != nil {
				return getErr
			}
			latest.UploadIDs, latest.UploadEtags = mp.UploadIDs, mp.UploadEtags
			mp = latest
		}
		return err
	})
	if err != nil {
		klog.Errorf("failed to record the commit in multipart %s: %v", blob.Name, err)
	}

	return c.finishSha256(ctx, blob)
}

// finishSha256 ends a committed multipart blob once its reverification is done.
func (c *BlobFromChunkController) finishSha256(ctx context.Context, blob *v1alpha1.Blob) error {
	done, err := c.verifySha256InBackground(ctx, blob)
	if !done {
		blob.Status.Phase = v1alpha1.BlobPhaseRunning
		return nil
	}
	if err != nil {
		utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseFailed)
		blob.Status.Conditions = v1alpha1.AppendConditions(blob.Status.Conditions, v1alpha1.Condition{
			Type:    "Sha256Verification",
			Message: err.Error(),
		})
		blob.Status.RunningChunks = 0
		blob.Status.PendingChunks = 0
		c.deleteChunksInNonFinalStates(ctx, blob)
		return nil
	}

	utils.SetBlobTerminalPhase(blob, v1alpha1.BlobPhaseSucceeded)
	return nil
}

// updateUploadEtags writes the part etags recorded in mp to the API server.
// mp usually comes from the informer cache and may be stale, so on a conflict
// the recorded parts are merged into the latest multipart and the update is retried.
func (c *BlobFromChunkController) updateUploadEtags(ctx context.Context, mp *v1alpha1.Multipart) error {
	etags := mp.UploadEtags
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		_, err := c.client.TaskV1alpha1().Multiparts().Update(ctx, mp, metav1.UpdateOptions{})
		if !apierrors.IsConflict(err) {
			return err
		}
		latest, getErr := c.client.TaskV1alpha1().Multiparts().Get(ctx, mp.Name, metav1.GetOptions{})
		if getErr != nil {
			return getErr
		}
		merged, changed := mergeUploadEtags(latest.UploadEtags, etags)
		if !changed {
			// The latest multipart already holds every part recorded here.
			return nil
		}
		latest.UploadEtags = merged
		mp = latest
		return err
	})
}

// mergeUploadEtags fills the parts missing from latest with those recorded in etags.
// It never overwrites a part latest already holds.
func mergeUploadEtags(latest, etags []v1alpha1.UploadEtags) ([]v1alpha1.UploadEtags, bool) {
	changed := false
	if missing := len(etags) - len(latest); missing > 0 {
		latest = append(latest, make([]v1alpha1.UploadEtags, missing)...)
		changed = true
	}
	for i, e := range etags {
		if latest[i].Size == 0 && len(latest[i].Etags) == 0 && (e.Size != 0 || len(e.Etags) != 0) {
			latest[i] = e
			changed = true
		}
	}
	return latest, changed
}

// needsSha256Verify tells whether any destination of the blob is read back for its sha256.
func needsSha256Verify(blob *v1alpha1.Blob) bool {
	return blob.Spec.ContentSha256 != "" && slices.ContainsFunc(blob.Spec.Destination, func(dst v1alpha1.BlobDestination) bool {
		return dst.ReverifySha256
	})
}

// verifyStarted tells whether the blob's reverification is running or has a result waiting.
func (c *BlobFromChunkController) verifyStarted(blob *v1alpha1.Blob) bool {
	c.verifyMut.Lock()
	defer c.verifyMut.Unlock()
	_, ok := c.verifies[blob.UID]
	return ok
}

// verifySha256InBackground reports the blob's reverification, starting it on the first call.
// The worker returns at once and the blob is queued again when the result is in.
func (c *BlobFromChunkController) verifySha256InBackground(ctx context.Context, blob *v1alpha1.Blob) (done bool, err error) {
	if !needsSha256Verify(blob) {
		return true, nil
	}

	c.verifyMut.Lock()
	defer c.verifyMut.Unlock()

	if v, ok := c.verifies[blob.UID]; ok {
		if !v.done {
			return false, nil
		}
		delete(c.verifies, blob.UID)
		return true, v.err
	}

	v := &sha256Verify{}
	c.verifies[blob.UID] = v
	blob = blob.DeepCopy()
	go func() {
		select {
		case c.verifySem <- struct{}{}:
		case <-ctx.Done():
			c.verifyMut.Lock()
			delete(c.verifies, blob.UID)
			c.verifyMut.Unlock()
			return
		}
		klog.Infof("Verifying sha256 of blob %s", blob.Name)
		err := c.verifySha256(ctx, blob)
		<-c.verifySem

		c.verifyMut.Lock()
		v.done, v.err = true, err
		c.verifyMut.Unlock()
		c.workqueue.Add(blob.Name)
	}()
	return false, nil
}

// partSize is the size of the part a succeeded chunk uploaded.
func partSize(chunk *v1alpha1.Chunk) int64 {
	if chunk.Spec.FirstPart != nil {
		return chunk.Status.SourceProgress
	}
	return chunk.Spec.Total
}

func (c *BlobFromChunkController) verifySha256(ctx context.Context, blob *v1alpha1.Blob) error {
	if blob.Spec.ContentSha256 == "" {
		return nil
	}

	g, ctx := errgroup.WithContext(ctx)

	for _, dst := range blob.Spec.Destination {
		if !dst.ReverifySha256 {
			continue
		}
		dst := dst

		s3 := c.s3[dst.Name]
		if s3 == nil {
			return fmt.Errorf("s3 client for destination %q not found", dst.Name)
		}

		g.Go(func() error {
			return verifyDestinationSha256(ctx, s3, &dst, blob.Spec.ContentSha256)
		})
	}
	return g.Wait()
}

func verifyDestinationSha256(ctx context.Context, s3 *sss.SSS, dst *v1alpha1.BlobDestination, contentSha256 string) error {
	reader, err := s3.Reader(ctx, dst.Path)
	if err != nil {
		return fmt.Errorf("failed to open reader for destination %q: %w", dst.Path, err)
	}
	defer reader.Close()

	hasher := sha256.New()
	if _, err := io.Copy(hasher, reader); err != nil {
		return fmt.Errorf("failed to read content for destination %q: %w", dst.Path, err)
	}

	calculatedHash := hex.EncodeToString(hasher.Sum(nil))
	if calculatedHash != contentSha256 {
		return fmt.Errorf("sha256 mismatch for destination %q: expected %s, got %s", dst.Path, contentSha256, calculatedHash)
	}
	return nil
}

// deleteChunksInNonFinalStates deletes chunks that are in Running, Pending, or Unknown states
// when a blob fails. This ensures cleanup of incomplete work when a blob cannot be completed.
func (c *BlobFromChunkController) deleteChunksInNonFinalStates(ctx context.Context, blob *v1alpha1.Blob) {
	chunks, err := chunkLister(c.chunkInformer.Informer().GetIndexer()).List(
		labels.Everything(),
		labels.SelectorFromSet(labels.Set{
			BlobNameAnnotationKey: blob.Name,
		}))
	if err != nil {
		klog.Errorf("failed to list chunks for blob %s during cleanup: %v", blob.Name, err)
		return
	}

	for _, chunk := range chunks {
		// Only delete chunks in non-final states (Running, Pending, Unknown)
		if chunk.Status.Phase == v1alpha1.ChunkPhaseRunning ||
			chunk.Status.Phase == v1alpha1.ChunkPhasePending ||
			chunk.Status.Phase == v1alpha1.ChunkPhaseUnknown {
			err := c.client.TaskV1alpha1().Chunks().Delete(ctx, chunk.Name, metav1.DeleteOptions{})
			if err != nil {
				if !apierrors.IsNotFound(err) {
					klog.Errorf("failed to delete chunk %s for failed blob %s: %v", chunk.Name, blob.Name, err)
				}
			} else {
				klog.Infof("Deleted chunk %s in %s state for failed blob %s", chunk.Name, chunk.Status.Phase, blob.Name)
			}
		}
	}
}
