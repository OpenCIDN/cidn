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
	"reflect"
	"testing"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
)

func TestMergeUploadEtags(t *testing.T) {
	a := v1alpha1.UploadEtags{Size: 1, Etags: []string{"a"}}
	b := v1alpha1.UploadEtags{Size: 2, Etags: []string{"b"}}
	c := v1alpha1.UploadEtags{Size: 3, Etags: []string{"c"}}

	tests := []struct {
		name        string
		latest      []v1alpha1.UploadEtags
		etags       []v1alpha1.UploadEtags
		want        []v1alpha1.UploadEtags
		wantChanged bool
	}{
		{"fill missing", []v1alpha1.UploadEtags{a, {}}, []v1alpha1.UploadEtags{{}, b}, []v1alpha1.UploadEtags{a, b}, true},
		{"extend", []v1alpha1.UploadEtags{a}, []v1alpha1.UploadEtags{a, {}, c}, []v1alpha1.UploadEtags{a, {}, c}, true},
		{"keep existing", []v1alpha1.UploadEtags{a, b}, []v1alpha1.UploadEtags{c, {}}, []v1alpha1.UploadEtags{a, b}, false},
		{"already merged", []v1alpha1.UploadEtags{a, b}, []v1alpha1.UploadEtags{a, b}, []v1alpha1.UploadEtags{a, b}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, changed := mergeUploadEtags(tt.latest, tt.etags)
			if changed != tt.wantChanged || !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("got %v, %v; want %v, %v", got, changed, tt.want, tt.wantChanged)
			}
		})
	}
}
