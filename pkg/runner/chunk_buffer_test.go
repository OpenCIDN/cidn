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

package runner

import (
	"bytes"
	"crypto/rand"
	"io"
	"os"
	"sync"
	"testing"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/wzshiming/ioswmr"
)

func newChunkFile(tb testing.TB) *os.File {
	tb.Helper()
	f, err := os.CreateTemp(tb.TempDir(), "cidn-chunk-")
	if err != nil {
		tb.Fatal(err)
	}
	tb.Cleanup(func() { f.Close() })
	return f
}

// The uploads read the chunk while the download still writes it, and the sha256
// reads it once more after: each reader gets all of it, from the start.
func TestChunkBufferGivesEveryReaderTheWholeChunk(t *testing.T) {
	content := make([]byte, 1<<20+123)
	if _, err := rand.Read(content); err != nil {
		t.Fatal(err)
	}

	swmr := ioswmr.NewSWMR(chunkBuffer{newChunkFile(t)})

	var wg sync.WaitGroup
	got := make([][]byte, 2)
	errs := make([]error, 2)
	for i := range got {
		reader := swmr.NewReader()
		wg.Add(1)
		go func() {
			defer wg.Done()
			got[i], errs[i] = io.ReadAll(reader)
		}()
	}

	// Written the way io.Copy does, in pieces of 32KiB.
	if _, err := io.CopyBuffer(swmr, onlyReader{bytes.NewReader(content)}, make([]byte, 32*1024)); err != nil {
		t.Fatal(err)
	}
	if err := swmr.Close(); err != nil {
		t.Fatal(err)
	}
	wg.Wait()

	late, err := io.ReadAll(swmr.NewReader())
	if err != nil {
		t.Fatal(err)
	}
	for i, b := range append(got, late) {
		if i < len(errs) && errs[i] != nil {
			t.Fatalf("reader %d: %v", i, errs[i])
		}
		if !bytes.Equal(b, content) {
			t.Errorf("reader %d read %d bytes that differ from the %d written", i, len(b), len(content))
		}
	}
}

// onlyReader hides the WriterTo of a reader, so io.CopyBuffer uses its buffer.
type onlyReader struct {
	io.Reader
}

// BenchmarkChunkBufferWrite writes a chunk the way a download does, to the file
// as the runner hands it to ioswmr and as ioswmr takes an *os.File, which it
// syncs after every write.
func BenchmarkChunkBufferWrite(b *testing.B) {
	const size = 64 << 20
	piece := make([]byte, 32*1024)
	for _, bc := range []struct {
		name   string
		buffer func(f *os.File) ioswmr.Buffer
	}{
		{"chunkBuffer", func(f *os.File) ioswmr.Buffer { return chunkBuffer{f} }},
		{"osFile", func(f *os.File) ioswmr.Buffer { return f }},
	} {
		b.Run(bc.name, func(b *testing.B) {
			b.SetBytes(size)
			for i := 0; i < b.N; i++ {
				f := newChunkFile(b)
				swmr := ioswmr.NewSWMR(bc.buffer(f))
				for written := 0; written < size; written += len(piece) {
					if _, err := swmr.Write(piece); err != nil {
						b.Fatal(err)
					}
				}
				swmr.Close()
				f.Close()
				os.Remove(f.Name())
			}
		})
	}
}

func TestChunkWithoutRoomForItsFileFailsRetryable(t *testing.T) {
	// No file can be created in a directory that is not there.
	t.Setenv("TMPDIR", t.TempDir()+"/gone")
	destination := startFailingDestination(t, testFailure{})
	chunk := newFirstPartChunk(startSource(t, testSource{content: testContent(4096)}), nil, destination)
	runner, client := newProcessRunner(t, chunk)
	runProcess(runner, chunk)

	status := waitForResult(t, client, chunk.Name).Status
	if _, found := v1alpha1.GetCondition(status.Conditions, "TempFileError"); status.Phase != v1alpha1.ChunkPhaseFailed || !found || !status.Retryable {
		t.Errorf("got phase=%s retryable=%t conditions=%v, want Failed, retryable with TempFileError", status.Phase, status.Retryable, status.Conditions)
	}
	if uploads := len(destination.arrived()); uploads != 0 {
		t.Errorf("the destination received %d uploads, want none", uploads)
	}
}
