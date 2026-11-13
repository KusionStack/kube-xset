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

package patches

import (
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"kusionstack.io/kube-xset/api"
)

// TestConcurrentPatchLifecycleE2E exercises the complete pure state-machine
// boundary used by admission and reconciliation: two API updates are captured
// before a reconcile, independently rolled out, one partition is rolled back,
// and then that patch is canceled without disturbing the other patch.
func TestConcurrentPatchLifecycleE2E(t *testing.T) {
	r0 := []byte(`{"spec":{"runtime":{"artifact":"v1","env":[{"name":"LOG_LEVEL","value":"info"}]}}}`)
	r1 := []byte(`{"spec":{"runtime":{"artifact":"v2","env":[{"name":"LOG_LEVEL","value":"info"}]}}}`)
	r2 := []byte(`{"spec":{"runtime":{"artifact":"v2","env":[{"name":"LOG_LEVEL","value":"debug"}]}}}`)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches}

	first, err := CaptureUpdate(r0, r1, plan, plan, CaptureOptions{
		SourceResourceVersion: "100", Replicas: 4, Schema: aseTemplateSchema,
	})
	if err != nil {
		t.Fatalf("capture P1: %v", err)
	}
	second, err := CaptureUpdate(r1, r2, first.Plan, first.Plan, CaptureOptions{
		SourceResourceVersion: "101", Replicas: 4, Schema: aseTemplateSchema,
	})
	if err != nil {
		t.Fatalf("capture P2: %v", err)
	}
	p1 := second.Plan.ActivePatches[0].ID
	p2 := second.Plan.ActivePatches[1].ID

	p1Partition, p2Partition := int32(3), int32(2)
	second.Plan.ActivePatches[0].Rollout.ByPartition.Partition = &p1Partition
	second.Plan.ActivePatches[1].Rollout.ByPartition.Partition = &p2Partition
	instances := []InstanceState{{ID: 0}, {ID: 1}, {ID: 2}, {ID: 3}}
	planned, err := PlanInstances(second.Plan, instances, PlanOptions{})
	if err != nil {
		t.Fatalf("plan independent rollout: %v", err)
	}
	assertDesiredVectors(t, planned, map[int][]string{
		0: {}, 1: {}, 2: {p2}, 3: {p1, p2},
	})

	// Persist the reached state, then roll P1 forward once and back once. P2
	// membership must remain unchanged throughout.
	for i := range instances {
		instances[i].AppliedPatchIDs = append([]string(nil), planned[i].DesiredPatchIDs...)
	}
	p1Partition = 2
	planned, err = PlanInstances(second.Plan, instances, PlanOptions{})
	if err != nil {
		t.Fatalf("plan P1 forward: %v", err)
	}
	for i := range instances {
		instances[i].AppliedPatchIDs = append([]string(nil), planned[i].DesiredPatchIDs...)
	}
	p1Partition = 3
	planned, err = PlanInstances(second.Plan, instances, PlanOptions{})
	if err != nil {
		t.Fatalf("plan P1 rollback: %v", err)
	}
	if got, want := planned[2].DesiredPatchIDs, []string{p2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("P1 rollback disturbed P2: got %#v, want %#v", got, want)
	}

	// The user's exact template reversal cancels P1. It remains in the journal
	// as Withdrawing until every instance has removed it.
	canceledHead := []byte(`{"spec":{"runtime":{"artifact":"v1","env":[{"name":"LOG_LEVEL","value":"debug"}]}}}`)
	canceled, err := CaptureUpdate(r2, canceledHead, second.Plan, second.Plan, CaptureOptions{
		SourceResourceVersion: "102", Replicas: 4, Schema: aseTemplateSchema,
	})
	if err != nil {
		t.Fatalf("cancel P1: %v", err)
	}
	if canceled.Plan.ActivePatches[0].ID != p1 || canceled.Plan.ActivePatches[0].Rollout.TargetState != api.PatchTargetStateAbsent {
		t.Fatalf("P1 was not retained as Withdrawing: %#v", canceled.Plan.ActivePatches[0])
	}
	planned, err = PlanInstances(canceled.Plan, instances, PlanOptions{})
	if err != nil {
		t.Fatalf("plan P1 withdrawal: %v", err)
	}
	for _, item := range planned {
		if containsString(item.DesiredPatchIDs, p1) {
			t.Fatalf("instance %d still desires canceled P1: %#v", item.ID, item.DesiredPatchIDs)
		}
		if item.ID >= 2 && !containsString(item.DesiredPatchIDs, p2) {
			t.Fatalf("instance %d lost independent P2: %#v", item.ID, item.DesiredPatchIDs)
		}
	}
}

// TestConcurrentPatchDeletionE2E exercises the cancel-by-deletion path end to
// end: an API update omits a journal entry, capture records it as retired and
// reverses its template effect, and reconciliation converges every instance
// reference into the post-deletion catalog without rolling instances back.
func TestConcurrentPatchDeletionE2E(t *testing.T) {
	r0 := []byte(`{"spec":{"runtime":{"artifact":"v1","env":[{"name":"LOG_LEVEL","value":"info"}]}}}`)
	r1 := []byte(`{"spec":{"runtime":{"artifact":"v2","env":[{"name":"LOG_LEVEL","value":"info"}]}}}`)
	r2 := []byte(`{"spec":{"runtime":{"artifact":"v2","env":[{"name":"LOG_LEVEL","value":"debug"}]}}}`)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches}

	first, err := CaptureUpdate(r0, r1, plan, plan, CaptureOptions{
		SourceResourceVersion: "200", Replicas: 2, Schema: aseTemplateSchema,
	})
	if err != nil {
		t.Fatalf("capture P1: %v", err)
	}
	second, err := CaptureUpdate(r1, r2, first.Plan, first.Plan, CaptureOptions{
		SourceResourceVersion: "201", Replicas: 2, Schema: aseTemplateSchema,
	})
	if err != nil {
		t.Fatalf("capture P2: %v", err)
	}
	p1 := second.Plan.ActivePatches[0].ID
	p2 := second.Plan.ActivePatches[1].ID
	// P2 is fully rolled out, so every identity must keep it after P1 is gone.
	zero := int32(0)
	second.Plan.ActivePatches[1].Rollout.ByPartition.Partition = &zero

	// The user deletes P1 by omitting it from the journal. The template passed
	// with the request still equals Head, so capture reverses P1 itself.
	deleteRequest := deepCopyPlan(second.Plan)
	deleteRequest.ActivePatches = []api.PatchRevision{deleteRequest.ActivePatches[1]}
	result, err := CaptureUpdate(r2, r2, second.Plan, deleteRequest, CaptureOptions{
		SourceResourceVersion: "202", Replicas: 2, Schema: aseTemplateSchema,
	})
	if err != nil {
		t.Fatalf("delete P1: %v", err)
	}
	if !result.Canceled || result.PatchID != p1 || len(result.Retired) != 1 || result.Retired[0].ID != p1 {
		t.Fatalf("delete result = %#v, want P1 retired", result)
	}
	if len(result.Plan.ActivePatches) != 1 || result.Plan.ActivePatches[0].ID != p2 {
		t.Fatalf("journal after deletion = %#v, want only P2", result.Plan.ActivePatches)
	}
	// Head must stay equal to Base plus remaining applied patches, so deleting
	// P1 removes only its own effect while P2 stays applied.
	deletedHead := []byte(`{"spec":{"runtime":{"artifact":"v1","env":[{"name":"LOG_LEVEL","value":"debug"}]}}}`)
	assertJSONEqual(t, result.Template, deletedHead)

	// Reconciliation rebuilds the catalog from the post-deletion Head and
	// resolves each instance payload back to a representable vector.
	base := testRevision("r0", 1, string(r0))
	history := []*appsv1.ControllerRevision{
		base,
		testRevision("r1", 2, string(r1)),
		testRevision("r2", 3, string(r2)),
	}
	catalog, err := BuildRevisionCatalog(base, history, result.Plan, testRevisionBuilder)
	if err != nil {
		t.Fatalf("build catalog: %v", err)
	}
	convergedP1, err := StripRetiredPatches(history[1].Data.Raw, result.Retired)
	if err != nil {
		t.Fatalf("strip P1 from r1: %v", err)
	}
	p1Instance, ok := catalog.RevisionForPayload(convergedP1)
	if !ok || p1Instance.Name != "r0" {
		t.Fatalf("P1 instance converged to %v, %v, want r0", p1Instance, ok)
	}
	convergedP1P2, err := StripRetiredPatches(history[2].Data.Raw, result.Retired)
	if err != nil {
		t.Fatalf("strip P1 from r2: %v", err)
	}
	p2Instance, ok := catalog.RevisionForPayload(convergedP1P2)
	if !ok {
		t.Fatalf("P1+P2 instance did not converge to a representable revision")
	}
	assertJSONEqual(t, p2Instance.Data.Raw, deletedHead)
	if ids, known := catalog.PatchIDsForRevision(p2Instance.Name); !known || !reflect.DeepEqual(ids, []string{p2}) {
		t.Fatalf("P1+P2 instance converged to patch vector %#v, %v, want [%s]", ids, known, p2)
	}

	planned, err := PlanInstances(result.Plan, []InstanceState{
		{ID: 0, AppliedPatchIDs: []string{p1}},
		{ID: 1, AppliedPatchIDs: []string{p1, p2}},
	}, PlanOptions{
		CommandLabelPrefix: "aseset.alipay.com/update-",
		BaseRevision:       p1Instance.Name,
		RetiredPatchIDs:    RetiredPatchIDs(result.Retired),
	})
	if err != nil {
		t.Fatalf("plan after deletion: %v", err)
	}
	if got := planned[0].CurrentPatchIDs; len(got) != 0 {
		t.Fatalf("identity 0 current patches = %#v, want retired P1 dropped", got)
	}
	if got, want := planned[0].DesiredPatchIDs, []string{p2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("identity 0 desired patches = %#v, want %#v (P2 is fully applied)", got, want)
	}
	if got, want := planned[1].CurrentPatchIDs, []string{p2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("identity 1 current patches = %#v, want %#v", got, want)
	}
	if got, want := planned[1].DesiredPatchIDs, []string{p2}; !reflect.DeepEqual(got, want) {
		t.Fatalf("identity 1 desired patches = %#v, want %#v", got, want)
	}
	if p1Instance.Name == p2Instance.Name {
		t.Fatalf("both instances converged to %q, want distinct post-deletion vectors", p1Instance.Name)
	}
}
