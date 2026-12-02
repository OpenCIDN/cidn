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
	"slices"
	"testing"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	"github.com/OpenCIDN/cidn/pkg/informers/externalversions"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/cache"
)

func newIndexedChunk(name, blobName, bearerName string) *v1alpha1.Chunk {
	chunk := &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{Name: name},
		Spec:       v1alpha1.ChunkSpec{BearerName: bearerName},
	}
	if blobName != "" {
		chunk.Annotations = map[string]string{BlobNameAnnotationKey: blobName}
	}
	return chunk
}

func sortedChunkNames(chunks []*v1alpha1.Chunk) []string {
	names := make([]string, 0, len(chunks))
	for _, chunk := range chunks {
		names = append(names, chunk.Name)
	}
	slices.Sort(names)
	return names
}

func TestChunkIndexes(t *testing.T) {
	factory := externalversions.NewSharedInformerFactory(fake.NewSimpleClientset(), 0)
	informer := factory.Task().V1alpha1().Chunks().Informer()
	indexer := informer.GetIndexer()

	// Chunks cached before the indexes are added are indexed too.
	for _, chunk := range []*v1alpha1.Chunk{
		newIndexedChunk("a-1", "a", "bearer-x"),
		newIndexedChunk("a-2", "a", ""),
		newIndexedChunk("b-1", "b", "bearer-x"),
		newIndexedChunk("loose", "", ""),
	} {
		if err := indexer.Add(chunk); err != nil {
			t.Fatal(err)
		}
	}

	addChunkIndexers(informer)
	// Every controller adds them; adding them again is harmless.
	addChunkIndexers(informer)

	if err := indexer.Add(newIndexedChunk("a-3", "a", "bearer-y")); err != nil {
		t.Fatal(err)
	}

	check := func(index, value string, want ...string) {
		t.Helper()
		got, err := chunksByIndex(indexer, index, value)
		if err != nil {
			t.Fatal(err)
		}
		if names := sortedChunkNames(got); !slices.Equal(names, want) {
			t.Errorf("%s=%s: got %v, want %v", index, value, names, want)
		}
	}

	check(chunkByBlobIndex, "a", "a-1", "a-2", "a-3")
	check(chunkByBlobIndex, "b", "b-1")
	check(chunkByBlobIndex, "missing")
	check(chunkByBearerIndex, "bearer-x", "a-1", "b-1")
	check(chunkByBearerIndex, "bearer-y", "a-3")

	if err := indexer.Delete(newIndexedChunk("a-1", "a", "bearer-x")); err != nil {
		t.Fatal(err)
	}
	check(chunkByBlobIndex, "a", "a-2", "a-3")
	check(chunkByBearerIndex, "bearer-x", "b-1")
}

// BenchmarkChunksOfBlob looks up one blob's chunks in a cache holding many blobs.
func BenchmarkChunksOfBlob(b *testing.B) {
	const blobs, chunksPerBlob = 1000, 20

	indexer := cache.NewIndexer(cache.MetaNamespaceKeyFunc, chunkIndexers)
	for i := 0; i < blobs; i++ {
		blobName := fmt.Sprintf("blob-%d", i)
		for j := 0; j < chunksPerBlob; j++ {
			if err := indexer.Add(newIndexedChunk(fmt.Sprintf("%s-%d", blobName, j), blobName, "")); err != nil {
				b.Fatal(err)
			}
		}
	}

	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		chunks, err := chunksOfBlob(indexer, fmt.Sprintf("blob-%d", i%blobs))
		if err != nil {
			b.Fatal(err)
		}
		if len(chunks) != chunksPerBlob {
			b.Fatalf("got %d chunks, want %d", len(chunks), chunksPerBlob)
		}
	}
}
