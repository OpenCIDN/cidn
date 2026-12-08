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

package apiserver

import (
	"reflect"
	"testing"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// The storage decodes what it watches into the internal version: a kind missing
// there is served and stored, but its watches never deliver a change.
func TestEveryKindIsRegisteredForTheInternalVersion(t *testing.T) {
	internal := Scheme.KnownTypes(schema.GroupVersion{Group: v1alpha1.GroupName, Version: runtime.APIVersionInternal})
	pkg := reflect.TypeOf(v1alpha1.Chunk{}).PkgPath()
	checked := 0
	for kind, typ := range Scheme.KnownTypes(v1alpha1.SchemeGroupVersion) {
		if typ.PkgPath() != pkg {
			continue
		}
		checked++
		if _, ok := internal[kind]; !ok {
			t.Errorf("kind %s is not registered for the internal version", kind)
		}
	}
	if checked == 0 {
		t.Fatal("no kinds found")
	}
}

func TestRunnersCanBeSelectedByPhase(t *testing.T) {
	gvk := v1alpha1.SchemeGroupVersion.WithKind(v1alpha1.RunnerKind)
	for _, label := range []string{"metadata.name", "status.phase"} {
		if _, _, err := Scheme.ConvertFieldLabel(gvk, label, "x"); err != nil {
			t.Errorf("field selector %s: %v", label, err)
		}
	}
}
