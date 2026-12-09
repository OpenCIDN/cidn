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
	"fmt"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"k8s.io/client-go/tools/cache"
	"k8s.io/klog/v2"
)

const (
	// chunkByBlobIndex indexes chunks by the blob named in their blob-name annotation.
	chunkByBlobIndex = "chunkByBlob"
	// chunkByBearerIndex indexes chunks by spec.bearerName.
	chunkByBearerIndex = "chunkByBearer"
	// chunkByHandlerIndex indexes the chunks not done by status.handlerName: a
	// chunk done keeps its handler until it is deleted, and holds nothing.
	chunkByHandlerIndex = "chunkByHandler"
	// chunkQueuedIndex holds, under chunkQueuedValue, the pending chunks nobody
	// holds, and under chunkAssignedValue those assigned to a runner and not started.
	chunkQueuedIndex   = "chunkQueued"
	chunkQueuedValue   = "queued"
	chunkAssignedValue = "assigned"
)

var chunkIndexers = cache.Indexers{
	chunkQueuedIndex: func(obj interface{}) ([]string, error) {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if !ok || chunk.Status.Phase != v1alpha1.ChunkPhasePending {
			return nil, nil
		}
		if chunk.Status.HandlerName == "" {
			return []string{chunkQueuedValue}, nil
		}
		return []string{chunkAssignedValue}, nil
	},
	chunkByHandlerIndex: func(obj interface{}) ([]string, error) {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if !ok {
			return nil, nil
		}
		switch chunk.Status.Phase {
		case v1alpha1.ChunkPhasePending, v1alpha1.ChunkPhaseRunning, v1alpha1.ChunkPhaseUnknown:
			if name := chunk.Status.HandlerName; name != "" {
				return []string{name}, nil
			}
		}
		return nil, nil
	},
	chunkByBlobIndex: func(obj interface{}) ([]string, error) {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if !ok {
			return nil, nil
		}
		if name := chunk.Annotations[BlobNameAnnotationKey]; name != "" {
			return []string{name}, nil
		}
		return nil, nil
	},
	chunkByBearerIndex: func(obj interface{}) ([]string, error) {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if !ok {
			return nil, nil
		}
		if name := chunk.Spec.BearerName; name != "" {
			return []string{name}, nil
		}
		return nil, nil
	},
}

// addChunkIndexers registers the chunk indexes on the shared informer, once.
// Every controller that looks chunks up by index calls it from its constructor.
func addChunkIndexers(informer cache.SharedIndexInformer) {
	existing := informer.GetIndexer().GetIndexers()
	missing := cache.Indexers{}
	for name, fn := range chunkIndexers {
		if _, ok := existing[name]; !ok {
			missing[name] = fn
		}
	}
	if len(missing) == 0 {
		return
	}
	if err := informer.AddIndexers(missing); err != nil {
		klog.Errorf("failed to add chunk indexers: %v", err)
	}
}

// chunksByIndex returns the cached chunks whose index value matches,
// without walking every chunk in the cache.
func chunksByIndex(indexer cache.Indexer, index, value string) ([]*v1alpha1.Chunk, error) {
	objs, err := indexer.ByIndex(index, value)
	if err != nil {
		return nil, err
	}
	chunks := make([]*v1alpha1.Chunk, 0, len(objs))
	for _, obj := range objs {
		chunk, ok := obj.(*v1alpha1.Chunk)
		if !ok {
			return nil, fmt.Errorf("unexpected object %T in chunk index %s", obj, index)
		}
		chunks = append(chunks, chunk)
	}
	return chunks, nil
}

// chunksOfBlob returns the cached chunks of the named blob.
func chunksOfBlob(indexer cache.Indexer, blobName string) ([]*v1alpha1.Chunk, error) {
	return chunksByIndex(indexer, chunkByBlobIndex, blobName)
}
