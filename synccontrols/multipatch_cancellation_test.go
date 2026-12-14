package synccontrols

import (
	"context"
	"reflect"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"kusionstack.io/kube-xset/api"
	xsetpatches "kusionstack.io/kube-xset/patches"
	"kusionstack.io/kube-xset/resourcecontexts"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestPendingDeletedPatchIDsUsesStatusMinusSpec(t *testing.T) {
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{{ID: "p2"}}}
	status := &api.MultiPatchRevisionStatus{PatchStatuses: []api.PatchRevisionStatus{{ID: "p2"}, {ID: "p1"}, {ID: "p1"}}}

	if got, want := xsetpatches.PendingDeletedPatchIDs(plan, status), []string{"p1"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("PendingDeletedPatchIDs() = %#v, want %#v", got, want)
	}
}

func TestCalculateMultiPatchStatusKeepsOrphanUntilContextConverges(t *testing.T) {
	state := &MultiPatchSyncContext{
		Plan: &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches},
		Status: &api.MultiPatchRevisionStatus{PatchStatuses: []api.PatchRevisionStatus{{
			ID: "p-deleted", UpdatedReplicas: 2,
		}}},
		PendingDeletedPatchIDs: []string{"p-deleted"},
	}
	syncContext := &SyncContext{MultiPatch: state}
	control := &RealSyncControl{}

	control.calculateMultiPatchStatus(syncContext)
	if got := state.Status.PatchStatuses; len(got) != 1 || got[0].ID != "p-deleted" {
		t.Fatalf("PatchStatuses after pending cancellation = %#v, want p-deleted tombstone", got)
	}

	state.CompletedDeletedPatchIDs = map[string]bool{"p-deleted": true}
	control.calculateMultiPatchStatus(syncContext)
	if len(state.Status.PatchStatuses) != 0 {
		t.Fatalf("PatchStatuses after context convergence = %#v, want tombstone removed", state.Status.PatchStatuses)
	}
}

func TestDeletedPatchConvergesOnlyResourceContextAndSurvivesRestart(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0"}}`)
	r1 := multiPatchTestRevision("r1", 2, `{"spec":{"a":"1"}}`)
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches}
	status := &api.MultiPatchRevisionStatus{PatchStatuses: []api.PatchRevisionStatus{{ID: "p1"}}}
	controller := &cancellationPatchController{
		syncControlTestController: syncControlTestController{plan: plan},
		status:                    status,
	}
	applied, err := resourcecontexts.EncodePatchIDs([]string{"p1"})
	if err != nil {
		t.Fatal(err)
	}
	detail := &api.ContextDetail{ID: 0, Data: map[string]string{
		testContextKey(api.EnumRevisionContextDataKey):        "r1",
		testContextKey(api.EnumAppliedPatchIDsContextDataKey): applied,
		testContextKey(api.EnumDesiredPatchIDsContextDataKey): applied,
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "instance-0", Namespace: "default", Labels: map[string]string{
		appsv1.ControllerRevisionHashLabelKey: "r1",
	}}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	contexts := &recordingResourceContexts{}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	control := &RealSyncControl{
		xsetController:         controller,
		xsetLabelAnnoMgr:       api.NewXSetLabelAnnotationManager(nil),
		resourceContextControl: contexts,
	}
	control.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	syncContext := &SyncContext{
		CurrentRevision: r0,
		UpdatedRevision: r0,
		Revisions:       []*appsv1.ControllerRevision{r0, r1},
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{0: detail},
	}

	for reconcile := 1; reconcile <= 2; reconcile++ {
		syncContext.MultiPatch = nil
		// A controller restart reconstructs history from persisted revisions;
		// virtual execution revisions from the prior process are not persisted.
		syncContext.Revisions = []*appsv1.ControllerRevision{r0, r1}
		if err := control.prepareMultiPatch(context.Background(), syncControlTestOwner(), syncContext); err != nil {
			t.Fatalf("reconcile %d prepareMultiPatch() error = %v", reconcile, err)
		}
		if got := wrapper.GetLabels()[appsv1.ControllerRevisionHashLabelKey]; got != "r1" {
			t.Fatalf("reconcile %d live revision label = %q, want unchanged r1", reconcile, got)
		}
		if got, _ := detail.Get(testContextKey(api.EnumRevisionContextDataKey)); got != "r0" {
			t.Fatalf("reconcile %d context revision = %q, want rebuild revision r0", reconcile, got)
		}
		if got := mustContextPatchIDs(t, detail, api.EnumAppliedPatchIDsContextDataKey); !reflect.DeepEqual(got, []string{"p1"}) {
			t.Fatalf("reconcile %d applied vector = %#v, want live vector [p1]", reconcile, got)
		}
		if got := mustContextPatchIDs(t, detail, api.EnumDesiredPatchIDsContextDataKey); len(got) != 0 {
			t.Fatalf("reconcile %d desired vector = %#v, want empty", reconcile, got)
		}
		if got, _ := detail.Get(testContextKey(api.EnumPatchUpdateDeferredContextDataKey)); got != "true" {
			t.Fatalf("reconcile %d deferred marker = %q, want true", reconcile, got)
		}
		infos := []*TargetUpdateInfo{{
			TargetWrapper:       wrapper,
			CurrentRevision:     r1,
			UpdateRevision:      syncContext.MultiPatch.DesiredRevisions[0],
			PatchUpdateDeferred: syncContext.MultiPatch.DeferredTargetUpdates[0],
		}}
		if selected := control.decideTargetToUpdate(controller, syncControlTestOwner(), infos); len(selected) != 0 {
			t.Fatalf("reconcile %d selected %d physical updates for a cancellation", reconcile, len(selected))
		}
		if !syncContext.MultiPatch.CompletedDeletedPatchIDs["p1"] {
			t.Fatalf("reconcile %d did not mark p1 context governance complete", reconcile)
		}
	}
	if contexts.updates == 0 {
		t.Fatal("ResourceContext was never persisted")
	}

	control.calculateMultiPatchStatus(syncContext)
	if len(syncContext.MultiPatch.Status.PatchStatuses) != 0 {
		t.Fatalf("status tombstone survived durable context convergence: %#v", syncContext.MultiPatch.Status.PatchStatuses)
	}

	// A later real rollout is distinct from cancellation. It clears the
	// deferred marker and re-enters the ordinary physical update path.
	r2 := multiPatchTestRevision("r2", 3, `{"spec":{"a":"0","b":"2"}}`)
	controller.status = copyMultiPatchStatus(syncContext.MultiPatch.Status)
	p2 := multiPatchTestPatch(t, "p2", `.spec.b`, `"2"`, `"0"`, 0)
	p2.Rollout.Type = api.PatchRolloutStrategyTypeByLabel
	p2.Rollout.ByPartition = nil
	p2.Rollout.ByLabel = &api.PatchByLabel{}
	controller.plan = &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{
		p2,
	}}
	wrapper.GetLabels()["test/patch-p2"] = xsetpatches.CommandApply
	syncContext.MultiPatch = nil
	syncContext.UpdatedRevision = r2
	syncContext.Revisions = []*appsv1.ControllerRevision{r0, r1, r2}
	if err := control.prepareMultiPatch(context.Background(), syncControlTestOwner(), syncContext); err != nil {
		t.Fatalf("later rollout prepareMultiPatch() error = %v", err)
	}
	if syncContext.MultiPatch.DeferredTargetUpdates[0] {
		t.Fatal("later rollout remained deferred")
	}
	if _, exists := detail.Get(testContextKey(api.EnumPatchUpdateDeferredContextDataKey)); exists {
		t.Fatal("later rollout did not clear deferred context marker")
	}
	if got := mustContextPatchIDs(t, detail, api.EnumDesiredPatchIDsContextDataKey); !reflect.DeepEqual(got, []string{"p2"}) {
		t.Fatalf("later rollout desired vector = %#v, want [p2]", got)
	}
	infos := []*TargetUpdateInfo{{
		TargetWrapper:   wrapper,
		CurrentRevision: r1,
		UpdateRevision:  syncContext.MultiPatch.DesiredRevisions[0],
	}}
	if selected := control.decideTargetToUpdate(controller, syncControlTestOwner(), infos); len(selected) != 1 {
		t.Fatalf("later rollout selected %d targets, want one physical update", len(selected))
	}
}

// A new ByLabel patch can have the same payload as a canceled patch that is
// still running. The active catalog then proves the new patch is already
// present; stale cancellation intent must not turn it into PendingRemove.
func TestCancelledPatchSameTemplateRepublishConvergesWithoutCommand(t *testing.T) {
	for _, tc := range []struct {
		name    string
		desired string
	}{
		{name: "empty cancellation intent", desired: `[]`},
		{name: "already satisfied intent with stale deferred marker", desired: `["p-new"]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0"}}`)
			r1 := multiPatchTestRevision("r1", 2, `{"spec":{"a":"1"}}`)
			patch := multiPatchTestPatch(t, "p-new", `.spec.a`, `"1"`, `"0"`, 0)
			patch.Rollout = api.PatchRolloutStrategy{
				Type: api.PatchRolloutStrategyTypeByLabel, ByLabel: &api.PatchByLabel{},
				TargetState: api.PatchTargetStateApplied,
			}
			controller := &cancellationPatchController{
				syncControlTestController: syncControlTestController{plan: &api.RevisionPlan{
					Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{patch},
				}},
				status: &api.MultiPatchRevisionStatus{},
			}
			detail := &api.ContextDetail{ID: 0, Data: map[string]string{
				testContextKey(api.EnumRevisionContextDataKey):            "r0",
				testContextKey(api.EnumAppliedPatchIDsContextDataKey):     `["p-old"]`,
				testContextKey(api.EnumDesiredPatchIDsContextDataKey):     tc.desired,
				testContextKey(api.EnumPatchUpdateDeferredContextDataKey): "true",
			}}
			pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "instance-0", Namespace: "default", Labels: map[string]string{
				appsv1.ControllerRevisionHashLabelKey: "r1",
			}}}
			wrapper := &TargetWrapper{ID: 0, Object: pod}
			scheme := runtime.NewScheme()
			if err := corev1.AddToScheme(scheme); err != nil {
				t.Fatal(err)
			}
			control := &RealSyncControl{
				xsetController: controller, xsetLabelAnnoMgr: api.NewXSetLabelAnnotationManager(nil),
				resourceContextControl: &recordingResourceContexts{},
			}
			control.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
			syncContext := &SyncContext{
				CurrentRevision: r0, UpdatedRevision: r1,
				TargetWrappers: []*TargetWrapper{wrapper}, OwnedIds: map[int]*api.ContextDetail{0: detail},
			}
			for reconcile := 0; reconcile < 3; reconcile++ {
				// Reconstruct execution state from persisted context and history,
				// as a restarted controller would, without issuing an apply command.
				syncContext.MultiPatch = nil
				syncContext.Revisions = []*appsv1.ControllerRevision{r0, r1}
				if err := control.prepareMultiPatch(context.Background(), syncControlTestOwner(), syncContext); err != nil {
					t.Fatal(err)
				}
				for _, key := range []api.ResourceContextKeyEnum{api.EnumAppliedPatchIDsContextDataKey, api.EnumDesiredPatchIDsContextDataKey} {
					if got := mustContextPatchIDs(t, detail, key); !reflect.DeepEqual(got, []string{"p-new"}) {
						t.Fatalf("reconcile %d context vector %v = %v, want [p-new]", reconcile, key, got)
					}
				}
				if syncContext.MultiPatch.DeferredTargetUpdates[0] {
					t.Fatal("satisfied target remains deferred")
				}
				if _, exists := detail.Get(testContextKey(api.EnumPatchUpdateDeferredContextDataKey)); exists {
					t.Fatal("persisted deferred marker was not cleared")
				}
				state, err := targetPatchState(syncControlTestOwner(), syncContext.MultiPatch, wrapper)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(state.AppliedPatchIDs, []string{"p-new"}) || !reflect.DeepEqual(state.DesiredPatchIDs, []string{"p-new"}) {
					t.Fatalf("unexpected patch snapshot: %+v", state)
				}
				if state.CurrentRevision != "r1" || state.DesiredRevision != "r1" {
					t.Fatalf("unexpected revision mismatch: %+v", state)
				}
				infos := []*TargetUpdateInfo{{
					TargetWrapper: wrapper, CurrentRevision: r1,
					UpdateRevision: syncContext.MultiPatch.DesiredRevisions[0], IsUpdatedRevision: true,
					PatchUpdateDeferred: syncContext.MultiPatch.DeferredTargetUpdates[0],
				}}
				if selected := control.decideTargetToUpdate(controller, syncControlTestOwner(), infos); len(selected) != 0 {
					t.Fatalf("selected %d physical updates for an already satisfied patch", len(selected))
				}
			}
		})
	}
}

func TestDeferredCancellationPlaceholderUsesContextRevision(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0"}}`)
	empty, err := resourcecontexts.EncodePatchIDs(nil)
	if err != nil {
		t.Fatal(err)
	}
	detail := &api.ContextDetail{ID: 0, Data: map[string]string{
		testContextKey(api.EnumRevisionContextDataKey):            "r0",
		testContextKey(api.EnumAppliedPatchIDsContextDataKey):     `["p1"]`,
		testContextKey(api.EnumDesiredPatchIDsContextDataKey):     empty,
		testContextKey(api.EnumPatchUpdateDeferredContextDataKey): "true",
	}}
	controller := &cancellationPatchController{
		syncControlTestController: syncControlTestController{plan: &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches}},
		status:                    &api.MultiPatchRevisionStatus{PatchStatuses: []api.PatchRevisionStatus{{ID: "p1"}}},
	}
	control := &RealSyncControl{xsetController: controller, xsetLabelAnnoMgr: api.NewXSetLabelAnnotationManager(nil), resourceContextControl: &syncControlTestResourceContexts{}}
	syncContext := &SyncContext{
		CurrentRevision: r0, UpdatedRevision: r0, Revisions: []*appsv1.ControllerRevision{r0},
		TargetWrappers: []*TargetWrapper{{ID: 0, PlaceHolder: true, ContextDetail: detail}},
		OwnedIds:       map[int]*api.ContextDetail{0: detail},
	}
	if err := control.prepareMultiPatch(context.Background(), syncControlTestOwner(), syncContext); err != nil {
		t.Fatal(err)
	}
	infos, err := control.attachTargetUpdateInfo(context.Background(), syncControlTestOwner(), syncContext)
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].UpdateRevision.Name != "r0" || !infos[0].IsUpdatedRevision {
		t.Fatalf("placeholder update info = %#v, want context rebuild revision r0 already selected", infos)
	}
	if got := mustContextPatchIDs(t, detail, api.EnumAppliedPatchIDsContextDataKey); len(got) != 0 {
		t.Fatalf("placeholder applied vector = %#v, want desired empty vector", got)
	}
	if _, exists := detail.Get(testContextKey(api.EnumPatchUpdateDeferredContextDataKey)); exists {
		t.Fatal("placeholder retained deferred marker")
	}
}

func TestDerivePendingDeletedPatchIDsUsesContextAndCommands(t *testing.T) {
	plan := &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches, ActivePatches: []api.PatchRevision{{ID: "p2"}}}
	status := &api.MultiPatchRevisionStatus{PatchStatuses: []api.PatchRevisionStatus{{ID: "p3"}}}
	identities := []multiPatchIdentity{
		{ID: 0, AppliedPatchIDs: []string{"p1", "p2"}},
		{ID: 1, DesiredPatchIDs: []string{"p2", "p4"}},
		{ID: 2, Labels: map[string]string{
			"test/patch-p5":       xsetpatches.CommandApply,
			"unrelated/label-key": "ignored",
		}},
	}

	got := derivePendingDeletedPatchIDs(plan, status, identities, "test/patch-")
	if want := []string{"p1", "p3", "p4", "p5"}; !reflect.DeepEqual(got, want) {
		t.Fatalf("derivePendingDeletedPatchIDs() = %#v, want %#v", got, want)
	}
}

// A crash between target updates and status persistence loses the patch status
// while the live target already carries the patch. ResourceContext persisted the
// desired intent before those updates, so deletion must still be treated as a
// cancellation instead of a physical rollback.
func TestLostStatusTombstoneRecoversFromContextIntent(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0"}}`)
	r1 := multiPatchTestRevision("r1", 2, `{"spec":{"a":"1"}}`)
	controller := &cancellationPatchController{
		syncControlTestController: syncControlTestController{plan: &api.RevisionPlan{Mode: api.RevisionModeConcurrentPatches}},
		// The patch status write was lost: status holds no entry for p1.
		status: &api.MultiPatchRevisionStatus{},
	}
	applied, err := resourcecontexts.EncodePatchIDs(nil)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := resourcecontexts.EncodePatchIDs([]string{"p1"})
	if err != nil {
		t.Fatal(err)
	}
	detail := &api.ContextDetail{ID: 0, Data: map[string]string{
		testContextKey(api.EnumRevisionContextDataKey):        "r1",
		testContextKey(api.EnumAppliedPatchIDsContextDataKey): applied,
		testContextKey(api.EnumDesiredPatchIDsContextDataKey): desired,
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "instance-0", Namespace: "default", Labels: map[string]string{
		appsv1.ControllerRevisionHashLabelKey: "r1",
	}}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	control := &RealSyncControl{
		xsetController:         controller,
		xsetLabelAnnoMgr:       api.NewXSetLabelAnnotationManager(nil),
		resourceContextControl: &recordingResourceContexts{},
	}
	control.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	syncContext := &SyncContext{
		CurrentRevision: r0,
		UpdatedRevision: r0,
		Revisions:       []*appsv1.ControllerRevision{r0, r1},
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{0: detail},
	}

	if err := control.prepareMultiPatch(context.Background(), syncControlTestOwner(), syncContext); err != nil {
		t.Fatalf("prepareMultiPatch() error = %v", err)
	}
	if got := syncContext.MultiPatch.PendingDeletedPatchIDs; !reflect.DeepEqual(got, []string{"p1"}) {
		t.Fatalf("pending deleted patch ids = %#v, want [p1] recovered from context intent", got)
	}
	if !syncContext.MultiPatch.DeferredTargetUpdates[0] {
		t.Fatal("live target carrying a status-less cancelled patch was not deferred")
	}
	infos := []*TargetUpdateInfo{{
		TargetWrapper:       wrapper,
		CurrentRevision:     r1,
		UpdateRevision:      syncContext.MultiPatch.DesiredRevisions[0],
		PatchUpdateDeferred: syncContext.MultiPatch.DeferredTargetUpdates[0],
	}}
	if selected := control.decideTargetToUpdate(controller, syncControlTestOwner(), infos); len(selected) != 0 {
		t.Fatalf("selected %d physical updates, want none: cancellation must not roll back a live target", len(selected))
	}
	if got := wrapper.GetLabels()[appsv1.ControllerRevisionHashLabelKey]; got != "r1" {
		t.Fatalf("live revision label = %q, want unchanged r1", got)
	}
	if got := mustContextPatchIDs(t, detail, api.EnumDesiredPatchIDsContextDataKey); len(got) != 0 {
		t.Fatalf("desired vector = %#v, want empty", got)
	}
	if got, _ := detail.Get(testContextKey(api.EnumPatchUpdateDeferredContextDataKey)); got != "true" {
		t.Fatalf("deferred marker = %q, want true", got)
	}
	if !syncContext.MultiPatch.CompletedDeletedPatchIDs["p1"] {
		t.Fatal("p1 context governance was not completed")
	}
}

// The persisted intent only defers a target when its live revision cannot be
// resolved in the active catalog (the crash-window signature). A target that
// demonstrably never received the cancelled patch must still consume the
// remaining rollout.
func TestCancelledPatchIntentDoesNotDeferResolvableTargets(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0"}}`)
	r1 := multiPatchTestRevision("r1", 2, `{"spec":{"a":"1"}}`)
	p0 := multiPatchTestPatch(t, "p0", `.spec.a`, `"1"`, `"0"`, 0)
	controller := &cancellationPatchController{
		syncControlTestController: syncControlTestController{plan: &api.RevisionPlan{
			Mode:          api.RevisionModeConcurrentPatches,
			ActivePatches: []api.PatchRevision{p0},
		}},
		status: &api.MultiPatchRevisionStatus{},
	}
	applied, err := resourcecontexts.EncodePatchIDs(nil)
	if err != nil {
		t.Fatal(err)
	}
	desired, err := resourcecontexts.EncodePatchIDs([]string{"p0", "p1"})
	if err != nil {
		t.Fatal(err)
	}
	detail := &api.ContextDetail{ID: 0, Data: map[string]string{
		testContextKey(api.EnumRevisionContextDataKey):        "r0",
		testContextKey(api.EnumAppliedPatchIDsContextDataKey): applied,
		testContextKey(api.EnumDesiredPatchIDsContextDataKey): desired,
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "instance-0", Namespace: "default", Labels: map[string]string{
		appsv1.ControllerRevisionHashLabelKey: "r0",
	}}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	control := &RealSyncControl{
		xsetController:         controller,
		xsetLabelAnnoMgr:       api.NewXSetLabelAnnotationManager(nil),
		resourceContextControl: &recordingResourceContexts{},
	}
	control.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	syncContext := &SyncContext{
		CurrentRevision: r0,
		UpdatedRevision: r0,
		Revisions:       []*appsv1.ControllerRevision{r0, r1},
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{0: detail},
	}

	if err := control.prepareMultiPatch(context.Background(), syncControlTestOwner(), syncContext); err != nil {
		t.Fatalf("prepareMultiPatch() error = %v", err)
	}
	if got := syncContext.MultiPatch.PendingDeletedPatchIDs; !reflect.DeepEqual(got, []string{"p1"}) {
		t.Fatalf("pending deleted patch ids = %#v, want [p1]", got)
	}
	if syncContext.MultiPatch.DeferredTargetUpdates[0] {
		t.Fatal("target whose live revision resolves in the catalog was deferred")
	}
	infos := []*TargetUpdateInfo{{
		TargetWrapper:       wrapper,
		CurrentRevision:     r0,
		UpdateRevision:      syncContext.MultiPatch.DesiredRevisions[0],
		PatchUpdateDeferred: syncContext.MultiPatch.DeferredTargetUpdates[0],
	}}
	if selected := control.decideTargetToUpdate(controller, syncControlTestOwner(), infos); len(selected) != 1 {
		t.Fatalf("selected %d targets, want one physical update for the remaining rollout", len(selected))
	}
}

// The deferred marker is rebuild intent, not a permanent exemption. Once the
// journal offers an active patch the target never received, that patch is real
// rollout work and the target must consume it even though its live payload
// still carries the cancelled patch. Otherwise cancellation wedges every later
// release for exactly the instances that were mid-rollout.
func TestDeferredCancellationDoesNotMaskLaterActivePatch(t *testing.T) {
	r0 := multiPatchTestRevision("r0", 1, `{"spec":{"a":"0"}}`)
	r1 := multiPatchTestRevision("r1", 2, `{"spec":{"a":"1"}}`)
	r2 := multiPatchTestRevision("r2", 3, `{"spec":{"a":"0","b":"2"}}`)
	p2 := multiPatchTestPatch(t, "p2", `.spec.b`, `"2"`, `"0"`, 0)
	controller := &cancellationPatchController{
		syncControlTestController: syncControlTestController{plan: &api.RevisionPlan{
			Mode:          api.RevisionModeConcurrentPatches,
			ActivePatches: []api.PatchRevision{p2},
		}},
		status: &api.MultiPatchRevisionStatus{},
	}
	applied, err := resourcecontexts.EncodePatchIDs([]string{"p1"})
	if err != nil {
		t.Fatal(err)
	}
	desired, err := resourcecontexts.EncodePatchIDs([]string{"p1", "p2"})
	if err != nil {
		t.Fatal(err)
	}
	detail := &api.ContextDetail{ID: 0, Data: map[string]string{
		testContextKey(api.EnumRevisionContextDataKey):            "r1",
		testContextKey(api.EnumAppliedPatchIDsContextDataKey):     applied,
		testContextKey(api.EnumDesiredPatchIDsContextDataKey):     desired,
		testContextKey(api.EnumPatchUpdateDeferredContextDataKey): "true",
	}}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "instance-0", Namespace: "default", Labels: map[string]string{
		appsv1.ControllerRevisionHashLabelKey: "r1",
	}}}
	wrapper := &TargetWrapper{Object: pod, ID: 0}
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	control := &RealSyncControl{
		xsetController:         controller,
		xsetLabelAnnoMgr:       api.NewXSetLabelAnnotationManager(nil),
		resourceContextControl: &recordingResourceContexts{},
	}
	control.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(pod).Build()
	syncContext := &SyncContext{
		CurrentRevision: r0,
		UpdatedRevision: r2,
		Revisions:       []*appsv1.ControllerRevision{r0, r1, r2},
		TargetWrappers:  []*TargetWrapper{wrapper},
		OwnedIds:        map[int]*api.ContextDetail{0: detail},
	}

	if err := control.prepareMultiPatch(context.Background(), syncControlTestOwner(), syncContext); err != nil {
		t.Fatalf("prepareMultiPatch() error = %v", err)
	}
	if got := syncContext.MultiPatch.PendingDeletedPatchIDs; !reflect.DeepEqual(got, []string{"p1"}) {
		t.Fatalf("pending deleted patch ids = %#v, want [p1]", got)
	}
	if syncContext.MultiPatch.DeferredTargetUpdates[0] {
		t.Fatal("a live target carrying a cancelled patch was deferred despite pending active work")
	}
	infos := []*TargetUpdateInfo{{
		TargetWrapper:       wrapper,
		CurrentRevision:     r1,
		UpdateRevision:      syncContext.MultiPatch.DesiredRevisions[0],
		PatchUpdateDeferred: syncContext.MultiPatch.DeferredTargetUpdates[0],
	}}
	if selected := control.decideTargetToUpdate(controller, syncControlTestOwner(), infos); len(selected) != 1 {
		t.Fatalf("selected %d targets, want one physical update for the later rollout", len(selected))
	}
}

type cancellationPatchController struct {
	syncControlTestController
	status *api.MultiPatchRevisionStatus
}

func (c *cancellationPatchController) GetMultiPatchStatus(api.XSetObject) *api.MultiPatchRevisionStatus {
	return c.status
}

func (*cancellationPatchController) BuildMultiPatchRevision(base *appsv1.ControllerRevision, patches []api.PatchRevision, name string) (*appsv1.ControllerRevision, error) {
	return multiPatchTestRevisionBuilder(base, patches, name)
}

type recordingResourceContexts struct {
	syncControlTestResourceContexts
	updates int
}

func (c *recordingResourceContexts) UpdateToTargetContext(context.Context, api.XSetObject, map[int]*api.ContextDetail) error {
	c.updates++
	return nil
}

func mustContextPatchIDs(t *testing.T, detail *api.ContextDetail, key api.ResourceContextKeyEnum) []string {
	t.Helper()
	raw, exists := detail.Get(testContextKey(key))
	if !exists {
		t.Fatalf("context key %v is absent", key)
	}
	ids, err := resourcecontexts.DecodePatchIDs(raw)
	if err != nil {
		t.Fatalf("decode context key %v: %v", key, err)
	}
	return ids
}
