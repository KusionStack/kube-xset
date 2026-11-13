/*
 * Copyright 2024-2026 KusionStack Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package synccontrols

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"kusionstack.io/kube-xset/api"
)

func TestConvergeRetiredPatchReferencesRewritesInstanceVector(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0","b":"0"}}`)
	r1 := multiPatchTestRevision("r1", 2, `{"spec":{"a":"1","b":"0"}}`)
	r2 := multiPatchTestRevision("r2", 3, `{"spec":{"a":"0","b":"2"}}`)
	zero := int32(0)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{
		multiPatchTestPatch(t, "p2", `.spec.b`, `"2"`, `"0"`, zero),
	}}
	retired := multiPatchTestPatch(t, "p1", `.spec.a`, `"1"`, `"0"`, zero)

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default",
		Name:      "instance-0",
		Labels: map[string]string{
			appsv1.ControllerRevisionHashLabelKey: "r1",
			"patch/p1":                            "apply",
		},
	}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	detail := &api.ContextDetail{ID: 0, Data: map[string]string{
		testContextKey(api.EnumRevisionContextDataKey): "r1",
	}}
	contexts := &syncControlTestResourceContexts{}
	control := &RealSyncControl{
		xControl:               &syncControlTestTargetControl{},
		resourceContextControl: contexts,
	}
	syncContext := &SyncContext{
		Revisions:       []*appsv1.ControllerRevision{r0, r1, r2},
		UpdatedRevision: r2,
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{0: detail},
	}
	identities := []multiPatchIdentity{{
		ID:           0,
		RevisionName: "r1",
		Labels:       map[string]string{appsv1.ControllerRevisionHashLabelKey: "r1", "patch/p1": "apply"},
	}}

	converged, err := control.convergeRetiredPatchReferences(
		context.Background(), syncControlTestOwner(), syncContext, plan, identities,
		[]api.PatchRevision{retired}, multiPatchTestRevisionBuilder, "patch/",
	)
	if err != nil {
		t.Fatalf("convergeRetiredPatchReferences() error = %v", err)
	}
	if converged[0].RevisionName != "r0" {
		t.Fatalf("identity revision = %q, want r0 (base without the retired patch)", converged[0].RevisionName)
	}
	if got := wrapper.GetLabels()[appsv1.ControllerRevisionHashLabelKey]; got != "r0" {
		t.Fatalf("instance revision label = %q, want r0", got)
	}
	if _, exists := wrapper.GetLabels()["patch/p1"]; exists {
		t.Fatalf("retired command label survived convergence: %#v", wrapper.GetLabels())
	}
	if got, _ := detail.Get(testContextKey(api.EnumRevisionContextDataKey)); got != "r0" {
		t.Fatalf("resource context revision = %q, want r0", got)
	}
}

func TestConvergeRetiredPatchReferencesLeavesResolvableInstancesAlone(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0","b":"0"}}`)
	r2 := multiPatchTestRevision("r2", 3, `{"spec":{"a":"1","b":"2"}}`)
	zero := int32(0)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{
		multiPatchTestPatch(t, "p1", `.spec.a`, `"1"`, `"0"`, zero),
		multiPatchTestPatch(t, "p2", `.spec.b`, `"2"`, `"0"`, zero),
	}}
	retired := multiPatchTestPatch(t, "p9", `.spec.c`, `"9"`, `"0"`, zero)

	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Namespace: "default",
		Name:      "instance-0",
		Labels:    map[string]string{appsv1.ControllerRevisionHashLabelKey: "r2"},
	}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	control := &RealSyncControl{
		xControl:               &syncControlTestTargetControl{},
		resourceContextControl: &syncControlTestResourceContexts{},
	}
	syncContext := &SyncContext{
		Revisions:       []*appsv1.ControllerRevision{r0, r2},
		UpdatedRevision: r2,
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{},
	}
	identities := []multiPatchIdentity{{
		ID:           0,
		RevisionName: "r2",
		Labels:       map[string]string{appsv1.ControllerRevisionHashLabelKey: "r2"},
	}}

	converged, err := control.convergeRetiredPatchReferences(
		context.Background(), syncControlTestOwner(), syncContext, plan, identities,
		[]api.PatchRevision{retired}, multiPatchTestRevisionBuilder, "patch/",
	)
	if err != nil {
		t.Fatalf("convergeRetiredPatchReferences() error = %v", err)
	}
	if converged[0].RevisionName != "r2" {
		t.Fatalf("identity revision = %q, want unchanged r2", converged[0].RevisionName)
	}
	if got := wrapper.GetLabels()[appsv1.ControllerRevisionHashLabelKey]; got != "r2" {
		t.Fatalf("instance revision label = %q, want unchanged r2", got)
	}
}
