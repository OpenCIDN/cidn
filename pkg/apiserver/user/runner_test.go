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

package user

import (
	"context"
	"testing"

	"k8s.io/apiserver/pkg/authentication/user"
	"k8s.io/apiserver/pkg/authorization/authorizer"
)

func TestRunnersReportThemselvesButLeaveTheSpecAlone(t *testing.T) {
	for _, tc := range []struct {
		verb, subresource string
		allow             bool
	}{
		{"get", "", true},
		{"list", "", true},
		{"watch", "", true},
		{"create", "", true},
		{"delete", "", true},
		{"update", "status", true},
		{"patch", "status", true},
		// Cordoning a runner is the administrator's.
		{"update", "", false},
		{"patch", "", false},
		{"deletecollection", "", false},
	} {
		decision, _, err := RunnerAuthorizer.Authorize(context.Background(), authorizer.AttributesRecord{
			User:            &user.DefaultInfo{Name: "runner", Groups: []string{RunnerGroup}},
			Verb:            tc.verb,
			Resource:        "runners",
			Subresource:     tc.subresource,
			ResourceRequest: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if got := decision == authorizer.DecisionAllow; got != tc.allow {
			t.Errorf("%s runners/%s: allowed %v, want %v", tc.verb, tc.subresource, got, tc.allow)
		}
	}
}
