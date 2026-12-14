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
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/clientset/versioned/fake"
	"github.com/OpenCIDN/cidn/pkg/controller"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"
)

func testBlob(name, display, group string, phase v1alpha1.BlobPhase) *v1alpha1.Blob {
	b := &v1alpha1.Blob{
		ObjectMeta: metav1.ObjectMeta{
			Name:          name,
			Annotations:   map[string]string{},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "x"}},
		},
		Spec: v1alpha1.BlobSpec{
			Source:       []v1alpha1.BlobSource{{URL: "https://example.com/" + name}},
			ChunksNumber: 2,
		},
		Status: v1alpha1.BlobStatus{Phase: phase, Total: 100, Progress: 10, RunningChunks: 1},
	}
	if display != "" {
		b.Annotations[v1alpha1.WebuiDisplayNameAnnotation] = display
	}
	if group != "" {
		b.Annotations[v1alpha1.WebuiGroupAnnotation] = group
	}
	return b
}

type sseEvent struct {
	name string
	data string
}

func readEvents(t *testing.T, sc *bufio.Scanner, out chan<- sseEvent) {
	t.Helper()
	var ev sseEvent
	for sc.Scan() {
		line := sc.Text()
		switch {
		case strings.HasPrefix(line, "event: "):
			ev.name = line[len("event: "):]
		case strings.HasPrefix(line, "data: "):
			ev.data = line[len("data: "):]
		case line == "" && ev.name != "":
			out <- ev
			ev = sseEvent{}
		}
	}
	close(out)
}

func next(t *testing.T, events <-chan sseEvent, name string) sseEvent {
	t.Helper()
	timeout := time.After(5 * time.Second)
	for {
		select {
		case ev, ok := <-events:
			if !ok {
				t.Fatalf("stream closed waiting for %s", name)
			}
			if ev.name == name {
				return ev
			}
		case <-timeout:
			t.Fatalf("timeout waiting for %s", name)
		}
	}
}

func TestEventsEndToEnd(t *testing.T) {
	client := fake.NewSimpleClientset(
		testBlob("a", "image-a", "g", v1alpha1.BlobPhaseRunning),
		testBlob("b", "image-b", "g", v1alpha1.BlobPhaseSucceeded),
		testBlob("hidden", "", "", v1alpha1.BlobPhaseRunning),
	)
	h := newHub(client, Options{UpdateInterval: 20 * time.Millisecond, IdleTimeout: 0})
	srv := httptest.NewServer(h.handler())
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/events?phase=Running&kind=blob", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if ct := resp.Header.Get("Content-Type"); ct != "text/event-stream" {
		t.Fatalf("content type = %q", ct)
	}

	events := make(chan sseEvent, 64)
	go readEvents(t, bufio.NewScanner(resp.Body), events)

	next(t, events, "HELLO")
	var snap []Entry
	if err := json.Unmarshal([]byte(next(t, events, "SNAPSHOT").data), &snap); err != nil {
		t.Fatal(err)
	}
	if len(snap) != 1 || snap[0].ID != "blob:a" || snap[0].Name != "image-a" {
		t.Fatalf("snapshot = %+v", snap)
	}
	var f facetsEvent
	if err := json.Unmarshal([]byte(next(t, events, "FACETS").data), &f); err != nil {
		t.Fatal(err)
	}
	if f.Matched != 1 || f.Counts[PhaseSucceeded] != 1 {
		t.Fatalf("facets = %+v", f)
	}
	next(t, events, "READY")

	// Progress on a is streamed; a finishing removes it from the Running filter.
	blob := testBlob("a", "image-a", "g", v1alpha1.BlobPhaseRunning)
	blob.Status.Progress = 50
	if _, err := client.TaskV1alpha1().Blobs().Update(ctx, blob, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	var ups []Entry
	if err := json.Unmarshal([]byte(next(t, events, "UPSERT").data), &ups); err != nil {
		t.Fatal(err)
	}
	if len(ups) != 1 || ups[0].Progress != 50 {
		t.Fatalf("upsert = %+v", ups)
	}

	blob.Status.Phase = v1alpha1.BlobPhaseSucceeded
	if _, err := client.TaskV1alpha1().Blobs().Update(ctx, blob, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if rm := next(t, events, "REMOVE").data; rm != `["blob:a"]` {
		t.Fatalf("remove = %s", rm)
	}

	// Group members endpoint.
	gr, err := http.Get(srv.URL + "/api/group?name=g")
	if err != nil {
		t.Fatal(err)
	}
	var members GroupMemberList
	_ = json.NewDecoder(gr.Body).Decode(&members)
	gr.Body.Close()
	if members.Total != 2 || len(members.Members) != 2 || members.Members[0].Name != "image-a" || members.Counts[PhaseSucceeded] != 2 {
		t.Fatalf("members = %+v", members)
	}

	// Disconnecting the last client stops the informers.
	cancel()
	deadline := time.Now().Add(5 * time.Second)
	for {
		h.mu.Lock()
		stopped := h.run == nil
		h.mu.Unlock()
		if stopped {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("informers were not stopped")
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func TestBlobNameAnnotationMatchesController(t *testing.T) {
	if blobNameAnnotation != controller.BlobNameAnnotationKey {
		t.Fatalf("blobNameAnnotation = %q, want %q", blobNameAnnotation, controller.BlobNameAnnotationKey)
	}
}

func TestTrimChunkKeepsRunnerFields(t *testing.T) {
	chunk := &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{Name: "c", Annotations: map[string]string{blobNameAnnotation: "b", "other": "x"}},
		Spec: v1alpha1.ChunkSpec{
			Source:      v1alpha1.ChunkHTTP{Request: v1alpha1.ChunkHTTPRequest{URL: "https://h/p?token=1", Headers: map[string]string{"a": "b"}}},
			Destination: []v1alpha1.ChunkHTTP{{Request: v1alpha1.ChunkHTTPRequest{URL: "https://d/p?token=2"}}},
		},
		Status: v1alpha1.ChunkStatus{HandlerName: "r1", Phase: v1alpha1.ChunkPhaseRunning, Progress: 7,
			SourceResponse: &v1alpha1.ChunkHTTPResponse{StatusCode: 503, Headers: map[string]string{"x": "y"}}, Etags: []string{"e"}},
	}
	obj, _ := trimChunk(chunk)
	c := obj.(*v1alpha1.Chunk)
	if c.Annotations[blobNameAnnotation] != "b" || len(c.Annotations) != 1 || c.Status.HandlerName != "r1" ||
		c.Status.Progress != 7 || c.Status.SourceResponse.StatusCode != 503 || c.Status.SourceResponse.Headers != nil ||
		c.Status.Etags != nil || c.Spec.Source.Request.URL != "" ||
		len(c.Spec.Destination) != 1 || c.Spec.Destination[0].Request.URL != "" {
		t.Fatalf("unexpected trimmed chunk: %+v", c)
	}
	if st := chunkStateOf(c); st != (chunkState{handler: "r1", blob: "b", progress: 7, running: true, code: 503}) {
		t.Fatalf("state = %+v", st)
	}

	// A chunk without a destination is light; one assigned and not started is pending.
	chunk.Spec.Destination = nil
	chunk.Status.Phase = v1alpha1.ChunkPhasePending
	obj, _ = trimChunk(chunk)
	if st := chunkStateOf(obj.(*v1alpha1.Chunk)); st != (chunkState{handler: "r1", blob: "b", progress: 7, pending: true, light: true, code: 503}) {
		t.Fatalf("state = %+v", st)
	}
}

func TestRunnersView(t *testing.T) {
	runner := &v1alpha1.Runner{
		ObjectMeta: metav1.ObjectMeta{Name: "r1"},
		Status: v1alpha1.RunnerStatus{
			Phase:    v1alpha1.RunnerPhaseReady,
			Version:  "v1",
			Capacity: map[string]int64{v1alpha1.RunnerCapacityChunks: 4},
			Hosts:    []v1alpha1.RunnerHostStatus{{Host: "src.example", Direction: v1alpha1.RunnerHostSource, Throughput: 10}},
		},
	}
	client := fake.NewSimpleClientset(testBlob("a", "image-a", "g", v1alpha1.BlobPhaseRunning), runner)
	h := newHub(client, Options{UpdateInterval: 20 * time.Millisecond, IdleTimeout: 0})
	srv := httptest.NewServer(h.handler())
	defer srv.Close()

	// The Runner informer is not waited for: have it synced before the snapshot.
	run := h.acquire()
	defer h.release()
	deadline := time.Now().Add(5 * time.Second)
	for {
		run.store.mu.Lock()
		n := len(run.store.reported)
		run.store.mu.Unlock()
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("runner was not observed")
		}
		time.Sleep(10 * time.Millisecond)
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/events?view=runners", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	events := make(chan sseEvent, 64)
	go readEvents(t, bufio.NewScanner(resp.Body), events)

	// No entry is streamed: the first events are the facets, the runners, then READY.
	var f facetsEvent
	if err := json.Unmarshal([]byte(next(t, events, "FACETS").data), &f); err != nil {
		t.Fatal(err)
	}
	var global facets
	if err := json.Unmarshal(f.Global, &global); err != nil {
		t.Fatal(err)
	}
	if f.Matched != 0 || global.RunnerSummary.Total != 1 || global.Kinds[KindBlob] != 1 {
		t.Fatalf("facets = %+v, global = %+v", f, global)
	}
	ev := <-events
	var runners []RunnerFacet
	if err := json.Unmarshal([]byte(ev.data), &runners); ev.name != "RUNNERS" || err != nil {
		t.Fatalf("event after FACETS = %+v (%v), want RUNNERS", ev, err)
	}
	if len(runners) != 1 || runners[0].Name != "r1" || runners[0].Version != "v1" || runners[0].Capacity != 4 ||
		len(runners[0].Hosts) != 1 || runners[0].Hosts[0].Host != "src.example" {
		t.Fatalf("runners = %+v", runners)
	}
	if ev := <-events; ev.name != "READY" || ev.data != "0" {
		t.Fatalf("event after RUNNERS = %+v, want READY 0", ev)
	}

	// A change of the runner is streamed.
	runner.Spec.Unschedulable = true
	if _, err := client.TaskV1alpha1().Runners().Update(ctx, runner, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(next(t, events, "RUNNERS").data), &runners); err != nil {
		t.Fatal(err)
	}
	if len(runners) != 1 || !runners[0].Unschedulable {
		t.Fatalf("runners = %+v", runners)
	}

	// What the runner transfers changes the summary, which is sent without the facets.
	runner.Status.Throughput.Ingress = 2048
	if _, err := client.TaskV1alpha1().Runners().Update(ctx, runner, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	timeout := time.After(5 * time.Second)
	for {
		select {
		case ev := <-events:
			if ev.name == "FACETS" && strings.Contains(ev.data, `"global"`) {
				t.Fatalf("global facets sent again for a change of the summary: %s", ev.data)
			}
			if ev.name != "SUMMARY" {
				continue
			}
			var sum RunnerSummary
			if err := json.Unmarshal([]byte(ev.data), &sum); err != nil || sum.Total != 1 || sum.Speed != 2048 {
				t.Fatalf("summary = %s (%v)", ev.data, err)
			}
			return
		case <-timeout:
			t.Fatal("timeout waiting for SUMMARY")
		}
	}
}

func TestSourceHost(t *testing.T) {
	for in, want := range map[string]string{
		"https://registry-1.docker.io/v2/x/blobs/sha256:1?token=secret": "registry-1.docker.io",
		"http://user:pass@example.com:8080?x=1":                         "example.com:8080",
		"ghcr.io":                                                       "ghcr.io",
		"":                                                              "",
	} {
		if got := sourceHost(in); got != want {
			t.Errorf("sourceHost(%q) = %q, want %q", in, got, want)
		}
	}
}

func TestTrimBlob(t *testing.T) {
	blob := testBlob("a", "image-a", "g", v1alpha1.BlobPhaseRunning)
	blob.Annotations[v1alpha1.ReleaseTTLAnnotation] = "1h"
	obj, _ := trimBlob(blob)
	b := obj.(*v1alpha1.Blob)
	if e := blobToEntry(b); e.TTL != 3600 {
		t.Fatalf("ttl = %d, want 3600", e.TTL)
	}
	if b.ManagedFields != nil || len(b.Spec.Source) != 1 || b.Spec.Source[0].URL != "example.com" ||
		b.Spec.ChunksNumber != 2 || b.Status.Progress != 10 {
		t.Fatalf("unexpected trimmed blob: %+v", b)
	}
	if e := blobToEntry(b); e == nil || e.Name != "image-a" || e.Group != "g" || len(e.Sources) != 1 || e.Sources[0] != "example.com" {
		t.Fatalf("entry = %+v", e)
	}
	obj, _ = trimBlob(testBlob("h", "", "", v1alpha1.BlobPhaseRunning))
	if b := obj.(*v1alpha1.Blob); b.Status.Total != 0 || blobToEntry(b) != nil {
		t.Fatalf("hidden blob kept data: %+v", b)
	}
}

// Group names hold slashes; the name is a query parameter so that a proxy which
// decodes an escaped slash in the path cannot break the route.
func TestGroupNameWithSlashes(t *testing.T) {
	const name = "docker.io/library/nginx:1.0"
	client := fake.NewSimpleClientset(testBlob("a", "image-a", name, v1alpha1.BlobPhaseRunning))
	h := newHub(client, Options{UpdateInterval: 20 * time.Millisecond, IdleTimeout: 0})
	srv := httptest.NewServer(h.handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/group?name=" + url.QueryEscape(name))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var members GroupMemberList
	if err := json.NewDecoder(resp.Body).Decode(&members); err != nil {
		t.Fatal(err)
	}
	if len(members.Members) != 1 || members.Members[0].ID != "blob:a" {
		t.Fatalf("members = %+v", members)
	}
}

// A chunk names the Blob it is a part of, so that the client can list it with that Blob.
func TestChunkEntryNamesItsBlob(t *testing.T) {
	chunk := &v1alpha1.Chunk{ObjectMeta: metav1.ObjectMeta{
		Name: "blob:part:a:1:0-9",
		Annotations: map[string]string{
			blobNameAnnotation:                  "a",
			v1alpha1.WebuiDisplayNameAnnotation: "Part 1/2 of image-a",
		},
	}}
	e := chunkToEntry(chunk)
	if e == nil || e.Parent != "blob:a" {
		t.Fatalf("entry = %+v, want parent blob:a", e)
	}

	delete(chunk.Annotations, blobNameAnnotation)
	if e := chunkToEntry(chunk); e == nil || e.Parent != "" {
		t.Fatalf("entry = %+v, want no parent", e)
	}

	a, b := &Entry{ID: "chunk:x", Parent: "blob:a"}, &Entry{ID: "chunk:x", Parent: "blob:b"}
	if sameContent(a, b) {
		t.Fatal("entries of different blobs are the same content")
	}
}

// A skipped first chunk has no size in its spec: its entry takes the size of the
// source response it skipped on, and is marked skipped.
func TestSkippedChunkEntryHasTheSourceSize(t *testing.T) {
	chunk := &v1alpha1.Chunk{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "blob:first:a",
			Annotations: map[string]string{v1alpha1.WebuiDisplayNameAnnotation: "Part 1 of image-a"},
		},
		Status: v1alpha1.ChunkStatus{
			Phase:          v1alpha1.ChunkPhaseSucceeded,
			Skipped:        true,
			SourceResponse: &v1alpha1.ChunkHTTPResponse{StatusCode: http.StatusOK, Headers: map[string]string{"content-length": "70000", "etag": "x"}},
		},
	}
	// The informer cache holds chunks as trimChunk leaves them.
	chunkToEntry := func(chunk *v1alpha1.Chunk) *Entry {
		obj, _ := trimChunk(chunk)
		return chunkToEntry(obj.(*v1alpha1.Chunk))
	}
	if obj, _ := trimChunk(chunk); len(obj.(*v1alpha1.Chunk).Status.SourceResponse.Headers) != 1 {
		t.Fatalf("trimmed headers = %v, want only content-length", obj.(*v1alpha1.Chunk).Status.SourceResponse.Headers)
	}
	e := chunkToEntry(chunk)
	if e == nil || !e.Skipped || e.Total != 70000 {
		t.Fatalf("entry = %+v, want skipped with total 70000", e)
	}

	chunk.Status.Skipped = false
	if e := chunkToEntry(chunk); e == nil || e.Skipped || e.Total != 0 {
		t.Fatalf("entry = %+v, want a transferred chunk without a spec total to stay unsized", e)
	}

	chunk.Status.Skipped = true
	chunk.Spec.Total = 30000
	if e := chunkToEntry(chunk); e == nil || e.Total != 30000 {
		t.Fatalf("entry = %+v, want the spec total to win", e)
	}

	if sameContent(&Entry{ID: "chunk:x"}, &Entry{ID: "chunk:x", Skipped: true}) {
		t.Fatal("a skipped and a transferred entry are the same content")
	}
}

// An entry is fetched by id whatever the filters of the stream; ids hold slashes
// and colons, so the id is a query parameter.
func TestEntryByID(t *testing.T) {
	const name = "docker.io/library/nginx:1.0"
	client := fake.NewSimpleClientset(testBlob(name, "image-a", "", v1alpha1.BlobPhaseRunning))
	h := newHub(client, Options{UpdateInterval: 20 * time.Millisecond, IdleTimeout: 0})
	srv := httptest.NewServer(h.handler())
	defer srv.Close()

	resp, err := http.Get(srv.URL + "/api/entry?id=" + url.QueryEscape("blob:"+name))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var e Entry
	if err := json.NewDecoder(resp.Body).Decode(&e); err != nil {
		t.Fatal(err)
	}
	if e.ID != "blob:"+name || e.Name != "image-a" {
		t.Fatalf("entry = %+v", e)
	}

	missing, err := http.Get(srv.URL + "/api/entry?id=blob:nope")
	if err != nil {
		t.Fatal(err)
	}
	defer missing.Body.Close()
	if missing.StatusCode != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", missing.StatusCode)
	}
}

// A client that stops reading and keeps its connection open is given up on after
// writeTimeout: its stream ends and, as the last one, lets the informers stop.
func TestStalledClientIsDropped(t *testing.T) {
	defer func(d time.Duration) { writeTimeout = d }(writeTimeout)
	writeTimeout = 200 * time.Millisecond

	// More than the socket buffers of the connection hold.
	pad := strings.Repeat("x", 2000)
	client := fake.NewSimpleClientset()
	for i := range 20000 {
		blob := testBlob(fmt.Sprintf("b%d", i), fmt.Sprintf("image-%d-%s", i, pad), "", v1alpha1.BlobPhaseRunning)
		if err := client.Tracker().Add(blob); err != nil {
			t.Fatal(err)
		}
	}
	h := newHub(client, Options{UpdateInterval: 20 * time.Millisecond, IdleTimeout: 0})
	srv := httptest.NewServer(h.handler())
	defer srv.Close()

	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	_ = conn.(*net.TCPConn).SetReadBuffer(4096)
	if _, err := fmt.Fprintf(conn, "GET /api/events HTTP/1.1\r\nHost: x\r\n\r\n"); err != nil {
		t.Fatal(err)
	}
	// The response is never read.

	started := false
	deadline := time.Now().Add(20 * time.Second)
	for {
		h.mu.Lock()
		refs, running := h.refs, h.run != nil
		h.mu.Unlock()
		started = started || refs > 0
		if started && refs == 0 && !running {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("stalled client still served: started = %v, refs = %d, informers running = %v", started, refs, running)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// A group is listed with a bounded number of members of each phase and the count of
// them all; the limit parameter asks for another bound.
func TestGroupMembersAreLimited(t *testing.T) {
	client := fake.NewSimpleClientset()
	for i := range defaultGroupMembers + 50 {
		if err := client.Tracker().Add(testBlob(fmt.Sprintf("ok-%04d", i), fmt.Sprintf("ok-%04d", i), "g", v1alpha1.BlobPhaseSucceeded)); err != nil {
			t.Fatal(err)
		}
	}
	for i := range 3 {
		if err := client.Tracker().Add(testBlob(fmt.Sprintf("bad-%d", i), fmt.Sprintf("bad-%d", i), "g", v1alpha1.BlobPhaseFailed)); err != nil {
			t.Fatal(err)
		}
	}
	h := newHub(client, Options{UpdateInterval: 20 * time.Millisecond, IdleTimeout: 0})
	srv := httptest.NewServer(h.handler())
	defer srv.Close()

	get := func(query string) GroupMemberList {
		t.Helper()
		resp, err := http.Get(srv.URL + "/api/group?name=g" + query)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var list GroupMemberList
		if err := json.NewDecoder(resp.Body).Decode(&list); err != nil {
			t.Fatal(err)
		}
		return list
	}

	list := get("")
	if list.Total != defaultGroupMembers+53 || list.Counts[PhaseSucceeded] != defaultGroupMembers+50 || list.Counts[PhaseFailed] != 3 {
		t.Fatalf("total = %d, counts = %v", list.Total, list.Counts)
	}
	// The failed members come first, all of them; the succeeded ones are cut short.
	if len(list.Members) != defaultGroupMembers+3 || list.Members[0].Name != "bad-0" || list.Members[3].Name != "ok-0000" {
		t.Fatalf("%d members, first %q, fourth %q", len(list.Members), list.Members[0].Name, list.Members[3].Name)
	}
	if list := get("&limit=2"); len(list.Members) != 4 || list.Total != defaultGroupMembers+53 {
		t.Fatalf("limit=2: %d members of %d", len(list.Members), list.Total)
	}
	if list := get("&limit=100000"); len(list.Members) != defaultGroupMembers+53 {
		t.Fatalf("limit=100000: %d members", len(list.Members))
	}

	// A group nobody is in lists nothing.
	resp, err := http.Get(srv.URL + "/api/group?name=none")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var none map[string]json.RawMessage
	if err := json.NewDecoder(resp.Body).Decode(&none); err != nil || string(none["members"]) != "[]" || string(none["total"]) != "0" {
		t.Fatalf("no such group = %v (%v)", none, err)
	}
}

// While the API server does not answer, the client is told that the server waits for
// it, instead of being left without a word.
func TestWaitingForAPIServer(t *testing.T) {
	defer func(d time.Duration) { waitingInterval = d }(waitingInterval)
	waitingInterval = 20 * time.Millisecond

	client := fake.NewSimpleClientset(testBlob("a", "image-a", "", v1alpha1.BlobPhaseRunning))
	release := make(chan struct{})
	client.PrependReactor("list", "blobs", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-release
		return false, nil, nil
	})
	h := newHub(client, Options{UpdateInterval: 20 * time.Millisecond, IdleTimeout: 0})
	srv := httptest.NewServer(h.handler())
	defer srv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/api/events", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	events := make(chan sseEvent, 64)
	go readEvents(t, bufio.NewScanner(resp.Body), events)

	if ev := <-events; ev.name != "HELLO" {
		t.Fatalf("first event = %+v, want HELLO", ev)
	}
	for range 2 {
		if ev := <-events; ev.name != "WAITING" {
			t.Fatalf("event while the API server does not answer = %+v, want WAITING", ev)
		}
	}
	close(release)
	if ev := next(t, events, "READY"); ev.data != "1" {
		t.Fatalf("READY = %q, want 1 entry", ev.data)
	}
	// With the snapshot sent, the server waits no more.
	timeout := time.After(100 * time.Millisecond)
	for {
		select {
		case ev := <-events:
			if ev.name == "WAITING" {
				t.Fatal("WAITING after READY")
			}
		case <-timeout:
			return
		}
	}
}
