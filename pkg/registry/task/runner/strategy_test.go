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
	"context"
	"testing"

	"github.com/OpenCIDN/cidn/pkg/apis/task/v1alpha1"
	"github.com/OpenCIDN/cidn/pkg/apiserver/user"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	utilruntime "k8s.io/apimachinery/pkg/util/runtime"
	authuser "k8s.io/apiserver/pkg/authentication/user"
	genericapirequest "k8s.io/apiserver/pkg/endpoints/request"
)

func newTestStrategy() *runnerStrategy {
	scheme := runtime.NewScheme()
	utilruntime.Must(v1alpha1.AddToScheme(scheme))
	return NewStrategy(scheme)
}

func newTestRunner() *v1alpha1.Runner {
	return &v1alpha1.Runner{
		ObjectMeta: metav1.ObjectMeta{Name: "runner-a"},
		Spec:       v1alpha1.RunnerSpec{Unschedulable: true},
		Status: v1alpha1.RunnerStatus{
			Phase:    v1alpha1.RunnerPhaseReady,
			Capacity: map[string]int64{v1alpha1.RunnerCapacityChunks: 3},
		},
	}
}

func TestSpecAndStatusUpdatesStayApart(t *testing.T) {
	strategy := newTestStrategy()
	old := newTestRunner()

	// A spec update, like cordoning the runner, cannot touch the status.
	update := old.DeepCopy()
	update.Spec.Unschedulable = false
	update.Status.Capacity[v1alpha1.RunnerCapacityChunks] = 9
	strategy.PrepareForUpdate(context.Background(), update, old)
	if update.Spec.Unschedulable || update.Status.Capacity[v1alpha1.RunnerCapacityChunks] != 3 {
		t.Errorf("spec update: got unschedulable %v capacity %v, want the new spec and the old status", update.Spec.Unschedulable, update.Status.Capacity)
	}

	// A status update, like a heartbeat, cannot undo a cordon.
	update = old.DeepCopy()
	update.Spec.Unschedulable = false
	update.Status.Capacity = map[string]int64{v1alpha1.RunnerCapacityChunks: 5}
	NewStatusStrategy(strategy).PrepareForUpdate(context.Background(), update, old)
	if !update.Spec.Unschedulable || update.Status.Capacity[v1alpha1.RunnerCapacityChunks] != 5 {
		t.Errorf("status update: got unschedulable %v capacity %v, want the old spec and the new status", update.Spec.Unschedulable, update.Status.Capacity)
	}
}

func TestNegativeCapacityIsRejected(t *testing.T) {
	runner := newTestRunner()
	runner.Status.Capacity[v1alpha1.RunnerCapacityLightChunks] = -1
	if errs := newTestStrategy().Validate(context.Background(), runner); len(errs) == 0 {
		t.Error("negative capacity accepted")
	}
}

func TestPhaseIsValidated(t *testing.T) {
	for phase, valid := range map[v1alpha1.RunnerPhase]bool{
		"":                           true,
		v1alpha1.RunnerPhaseReady:    true,
		v1alpha1.RunnerPhaseDraining: true,
		v1alpha1.RunnerPhaseUnknown:  true,
		"Sleeping":                   false,
	} {
		runner := newTestRunner()
		runner.Status.Phase = phase
		errs := newTestStrategy().Validate(context.Background(), runner)
		if valid != (len(errs) == 0) {
			t.Errorf("phase %q: got errors %v, want valid %v", phase, errs, valid)
		}
	}
}

func TestHostsAreValidated(t *testing.T) {
	valid := newTestRunner()
	valid.Status.Throughput = v1alpha1.RunnerThroughput{Ingress: 100, Egress: 50}
	valid.Status.Hosts = []v1alpha1.RunnerHostStatus{{Host: "registry.example", Direction: v1alpha1.RunnerHostSource, Throughput: 100}}
	if errs := newTestStrategy().Validate(context.Background(), valid); len(errs) != 0 {
		t.Fatalf("valid hosts rejected: %v", errs)
	}

	for name, mutate := range map[string]func(*v1alpha1.Runner){
		"negative ingress": func(r *v1alpha1.Runner) { r.Status.Throughput.Ingress = -1 },
		"no host":          func(r *v1alpha1.Runner) { r.Status.Hosts[0].Host = "" },
		"bad direction":    func(r *v1alpha1.Runner) { r.Status.Hosts[0].Direction = "Sideways" },
		"too many hosts": func(r *v1alpha1.Runner) {
			for len(r.Status.Hosts) <= v1alpha1.MaxRunnerHosts {
				r.Status.Hosts = append(r.Status.Hosts, r.Status.Hosts[0])
			}
		},
	} {
		runner := valid.DeepCopy()
		mutate(runner)
		if errs := newTestStrategy().Validate(context.Background(), runner); len(errs) == 0 {
			t.Errorf("%s: accepted", name)
		}
	}
}

func TestRunnersCanBeSelectedByNameAndPhase(t *testing.T) {
	set := SelectableFields(newTestRunner())
	for _, selector := range []string{"metadata.name=runner-a", "status.phase=Ready"} {
		if !fields.ParseSelectorOrDie(selector).Matches(set) {
			t.Errorf("%s does not match", selector)
		}
	}
}

func TestARunnerCannotSetItsSpecWhenItRegisters(t *testing.T) {
	strategy := newTestStrategy()
	as := func(groups ...string) context.Context {
		return genericapirequest.WithUser(context.Background(), &authuser.DefaultInfo{Name: "u", Groups: groups})
	}

	runner := newTestRunner()
	strategy.PrepareForCreate(as(user.RunnerGroup), runner)
	if runner.Spec.Unschedulable {
		t.Error("a runner registered itself with a spec")
	}
	if runner.Status.Capacity[v1alpha1.RunnerCapacityChunks] != 3 {
		t.Errorf("capacity = %v, want the status the runner registers with", runner.Status.Capacity)
	}

	// Anyone else allowed to create a Runner sets its spec.
	for _, ctx := range []context.Context{context.Background(), as(user.ControllerManagerGroup)} {
		runner := newTestRunner()
		strategy.PrepareForCreate(ctx, runner)
		if !runner.Spec.Unschedulable {
			t.Error("spec dropped for a creator that is not a runner")
		}
	}
}
