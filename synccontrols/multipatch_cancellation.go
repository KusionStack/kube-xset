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
	"encoding/json"
	"fmt"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/types"
	"kusionstack.io/kube-xset/api"
	xsetpatches "kusionstack.io/kube-xset/patches"
	"kusionstack.io/kube-xset/resourcecontexts"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// derivePendingDeletedPatchIDs extends the status journal with vectors and
// command labels observed on live targets. Patch status is written after target
// updates, so a crash in between leaves a patch absent from both status and
// spec while live targets already carry it. Context vectors and command labels
// are persisted before those updates, so they keep the cancellation observable.
func derivePendingDeletedPatchIDs(
	plan *api.RevisionPlan,
	status *api.MultiPatchRevisionStatus,
	identities []multiPatchIdentity,
	commandPrefix string,
) []string {
	pending := xsetpatches.PendingDeletedPatchIDs(plan, status)
	active := make(map[string]struct{}, len(plan.ActivePatches))
	for i := range plan.ActivePatches {
		active[plan.ActivePatches[i].ID] = struct{}{}
	}
	seen := make(map[string]struct{}, len(pending))
	for _, id := range pending {
		seen[id] = struct{}{}
	}
	add := func(id string) {
		if id == "" {
			return
		}
		if _, exists := active[id]; exists {
			return
		}
		if _, exists := seen[id]; exists {
			return
		}
		seen[id] = struct{}{}
		pending = append(pending, id)
	}
	for i := range identities {
		identity := &identities[i]
		for _, id := range identity.AppliedPatchIDs {
			add(id)
		}
		for _, id := range identity.DesiredPatchIDs {
			add(id)
		}
		if commandPrefix == "" {
			continue
		}
		for key := range identity.Labels {
			if strings.HasPrefix(key, commandPrefix) {
				add(strings.TrimPrefix(key, commandPrefix))
			}
		}
	}
	sort.Strings(pending)
	return pending
}

// convergeMultiPatchContexts persists actual and desired patch identity
// separately. A cancellation changes rebuild intent only: a live target keeps
// its payload and controller-revision-hash until another rollout updates it.
func (r *RealSyncControl) convergeMultiPatchContexts(
	ctx context.Context,
	xsetObject api.XSetObject,
	syncContext *SyncContext,
	identities []multiPatchIdentity,
	state *MultiPatchSyncContext,
	commandPrefix string,
) error {
	changed := false
	state.CompletedDeletedPatchIDs = make(map[string]bool, len(state.PendingDeletedPatchIDs))
	wrappers := make(map[int]*TargetWrapper, len(syncContext.TargetWrappers))
	for _, wrapper := range syncContext.TargetWrappers {
		wrappers[wrapper.ID] = wrapper
	}

	for i := range identities {
		identity := &identities[i]
		detail := syncContext.OwnedIds[identity.ID]
		if detail == nil {
			return fmt.Errorf("resource context for identity %d not found", identity.ID)
		}
		planned := state.InstancePlans[identity.ID]
		desired := append([]string(nil), planned.DesiredPatchIDs...)
		desiredRevision := state.DesiredRevisions[identity.ID]
		if desiredRevision == nil {
			return fmt.Errorf("desired revision for identity %d not found", identity.ID)
		}

		applied := append([]string(nil), state.CurrentPatchIDs[identity.ID]...)
		wrapper := wrappers[identity.ID]
		live := wrapper != nil && !wrapper.PlaceHolder
		if !live {
			// A placeholder has no running payload to preserve. Its next creation
			// consumes the desired context revision, so actual identity converges too.
			applied = append([]string(nil), desired...)
			state.CurrentPatchIDs[identity.ID] = append([]string(nil), applied...)
		}

		deferred := false
		if live {
			baseline := identity.DesiredPatchIDs
			if baseline == nil {
				baseline = applied
			}
			cancellationOnly := xsetpatches.ConvergePatchIDs(baseline, state.PendingDeletedPatchIDs)
			// Status is persisted after target updates, so a crash can lose the
			// tombstone while the update itself survived. The desired vector is
			// persisted before those updates; if the live revision is outside the
			// active catalog it may already embed the cancelled patch.
			cancelledIntent := state.ContextAppliedPatchIDs[identity.ID] &&
				containsAnyPatchID(identity.DesiredPatchIDs, state.PendingDeletedPatchIDs)
			// Deferral may only explain a revision mismatch caused by removing
			// cancelled patches. An active patch the target never received is
			// genuine rollout work: keeping the target deferred would wedge the
			// release that follows a cancellation.
			deferred = desiredRevision.Name != identity.RevisionName &&
				patchIDSlicesEqual(cancellationOnly, desired) &&
				!introducesUnappliedActivePatch(desired, applied, state.PendingDeletedPatchIDs) &&
				(identity.PatchUpdateDeferred ||
					containsAnyPatchID(applied, state.PendingDeletedPatchIDs) ||
					cancelledIntent)
		}
		state.DeferredTargetUpdates[identity.ID] = deferred

		appliedRaw, err := resourcecontexts.EncodePatchIDs(applied)
		if err != nil {
			return err
		}
		desiredRaw, err := resourcecontexts.EncodePatchIDs(desired)
		if err != nil {
			return err
		}
		changed = putContextValue(r, detail, api.EnumAppliedPatchIDsContextDataKey, appliedRaw) || changed
		changed = putContextValue(r, detail, api.EnumDesiredPatchIDsContextDataKey, desiredRaw) || changed
		changed = putContextValue(r, detail, api.EnumRevisionContextDataKey, desiredRevision.Name) || changed
		if deferred {
			changed = putContextValue(r, detail, api.EnumPatchUpdateDeferredContextDataKey, "true") || changed
		} else if _, exists := r.resourceContextControl.Get(detail, api.EnumPatchUpdateDeferredContextDataKey); exists {
			r.resourceContextControl.Remove(detail, api.EnumPatchUpdateDeferredContextDataKey)
			changed = true
		}

		if live && commandPrefix != "" {
			if commandChanged, err := r.removeCancelledPatchCommands(ctx, wrapper, commandPrefix, state.PendingDeletedPatchIDs); err != nil {
				return err
			} else if commandChanged {
				identity.Labels = wrapper.GetLabels()
			}
		}
	}

	if changed {
		if err := r.resourceContextControl.UpdateToTargetContext(ctx, xsetObject, syncContext.OwnedIds); err != nil {
			return fmt.Errorf("persist multi-patch identity intent: %w", err)
		}
	}

	// Completion is evaluated from the values that have now been durably
	// persisted. A restart between this point and status update repeats the
	// same checks and safely removes the tombstone.
	for _, patchID := range state.PendingDeletedPatchIDs {
		complete := true
		for id, detail := range syncContext.OwnedIds {
			raw, exists := r.resourceContextControl.Get(detail, api.EnumDesiredPatchIDsContextDataKey)
			if !exists {
				complete = false
				break
			}
			ids, err := resourcecontexts.DecodePatchIDs(raw)
			if err != nil || containsPatchID(ids, patchID) {
				complete = false
				break
			}
			desiredRevision := state.DesiredRevisions[id]
			if desiredRevision == nil || !r.resourceContextControl.Contains(detail, api.EnumRevisionContextDataKey, desiredRevision.Name) {
				complete = false
				break
			}
		}
		state.CompletedDeletedPatchIDs[patchID] = complete
	}
	return nil
}

func putContextValue(r *RealSyncControl, detail *api.ContextDetail, key api.ResourceContextKeyEnum, value string) bool {
	if r.resourceContextControl.Contains(detail, key, value) {
		return false
	}
	r.resourceContextControl.Put(detail, key, value)
	return true
}

func patchIDSlicesEqual(left, right []string) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func containsAnyPatchID(values, candidates []string) bool {
	for _, candidate := range candidates {
		if containsPatchID(values, candidate) {
			return true
		}
	}
	return false
}

// introducesUnappliedActivePatch reports whether desired asks a live target to
// install a patch it has never carried and cancellation did not retire.
func introducesUnappliedActivePatch(desired, applied, pendingDeleted []string) bool {
	for _, id := range desired {
		if containsPatchID(applied, id) || containsPatchID(pendingDeleted, id) {
			continue
		}
		return true
	}
	return false
}

func (r *RealSyncControl) removeCancelledPatchCommands(
	ctx context.Context,
	target *TargetWrapper,
	commandPrefix string,
	patchIDs []string,
) (bool, error) {
	current := target.GetLabels()
	keys := make([]string, 0, len(patchIDs))
	for _, patchID := range patchIDs {
		key := commandPrefix + patchID
		if _, exists := current[key]; exists {
			keys = append(keys, key)
		}
	}
	if len(keys) == 0 {
		return false, nil
	}
	sort.Strings(keys)
	operations := make([]map[string]interface{}, 0, len(keys)*2)
	updated := make(map[string]string, len(current))
	for key, value := range current {
		updated[key] = value
	}
	for _, key := range keys {
		path := "/metadata/labels/" + escapeJSONPointerToken(key)
		operations = append(operations,
			map[string]interface{}{"op": "test", "path": path, "value": current[key]},
			map[string]interface{}{"op": "remove", "path": path},
		)
		delete(updated, key)
	}
	raw, err := json.Marshal(operations)
	if err != nil {
		return false, err
	}
	if err := r.xControl.PatchTarget(ctx, target.Object, client.RawPatch(types.JSONPatchType, raw)); err != nil {
		return false, fmt.Errorf("remove cancelled patch commands from %s/%s: %w", target.GetNamespace(), target.GetName(), err)
	}
	target.SetLabels(updated)
	return true, nil
}
