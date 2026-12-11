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
	"net/url"
	"testing"
)

func TestFilterMatch(t *testing.T) {
	mk := func(e Entry) *Entry {
		e.finish(nil)
		return &e
	}
	blob := mk(Entry{ID: "blob:a", Kind: KindBlob, Name: "docker.io/library/nginx:latest", Group: "nginx", Tags: []string{"amd64", "prod"}, Phase: PhaseRunning})
	failed := mk(Entry{ID: "chunk:b", Kind: KindChunk, Name: "Part 1 of x", Phase: PhaseFailed, Errors: []string{"Timeout: dial tcp i/o timeout"}})
	group := mk(Entry{ID: "group:nginx", Kind: KindGroup, Name: "nginx", Phase: PhaseRunning, Members: &MemberStats{Total: 2, Failed: 1}})
	partialGroup := mk(Entry{ID: "group:p", Kind: KindGroup, Name: "p", Phase: PhasePartial, Members: &MemberStats{Total: 8, Succeeded: 7, Failed: 1}})
	unknown := mk(Entry{ID: "blob:u", Kind: KindBlob, Name: "u", Phase: "Unknown"})
	held := mk(Entry{ID: "chunk:h", Kind: KindChunk, Name: "h", Phase: PhaseRunning, Handler: "runner-1", Sources: []string{"ghcr.io", "quay.io"}, Retry: 2, StatusCode: 503})

	tests := []struct {
		query string
		e     *Entry
		want  bool
	}{
		{"", blob, true},
		{"phase=running", blob, true},
		{"phase=Failed,Succeeded", blob, false},
		{"phase=Pending", unknown, true},
		{"kind=chunk", blob, false},
		{"kind=blob&kind=group", group, true},
		{"tag=amd64", blob, true},
		{"tag=amd64,prod", blob, true},
		{"tag=amd64&tag=arm64", blob, false},
		{"group=nginx", blob, true},
		{"group=nginx", group, true},
		{"group=nginx", failed, false},
		{"view=groups", blob, false},
		{"view=groups", group, true},
		{"view=groups&kind=blob", group, true},
		{"view=groups&kind=blob", blob, false},
		{"view=runners", blob, false},
		{"view=runners", failed, false},
		{"view=runners", group, false},
		{"view=runners&kind=blob", blob, false},
		{"view=items", blob, true},
		{"view=items", failed, true},
		{"view=items", group, false},
		{"view=items&kind=group", group, false},
		{"view=items&kind=group", blob, true},
		{"view=items&kind=chunk", blob, false},
		{"view=items&kind=chunk", failed, true},
		{"view=items&group=nginx", blob, true},
		{"view=items&group=nginx", group, false},
		{"q=NGINX", blob, true},
		{"q=nginx+latest", blob, true},
		{"q=nginx+-latest", blob, false},
		{"q=prod", blob, true},
		{"q=timeout", failed, true},
		{"q=-timeout", failed, false},
		{"error=1", blob, false},
		{"error=1", failed, true},
		{"error=true", group, true},
		{"handler=runner-1", held, true},
		{"handler=runner-2,runner-1", held, true},
		{"handler=runner-2", held, false},
		{"handler=runner-1", blob, false},
		{"source=quay.io", held, true},
		{"source=docker.io", held, false},
		{"retried=1", held, true},
		{"retried=1", blob, false},
		{"q=quay", held, true},
		{"q=runner-1", held, true},
		{"code=503", held, true},
		{"code=404,503", held, true},
		{"code=404", held, false},
		{"code=503", blob, false},
		{"phase=Partial", partialGroup, true},
		{"phase=Failed", partialGroup, false},
		{"phase=Partial", group, false},
		{"phase=Partial", blob, false},
		{"partial=1", partialGroup, true}, // links from before the Partial phase
		{"partial=1&phase=Running", partialGroup, true},
		{"partial=1", group, false},
	}
	for _, tt := range tests {
		q, err := url.ParseQuery(tt.query)
		if err != nil {
			t.Fatal(err)
		}
		f := ParseFilter(q)
		if got := f.Match(tt.e); got != tt.want {
			t.Errorf("%q on %s = %v, want %v", tt.query, tt.e.ID, got, tt.want)
		}
		if want := q.Get("view") == ViewRunners; f.Runners != want {
			t.Errorf("%q: Runners = %v, want %v", tt.query, f.Runners, want)
		}
	}
}
