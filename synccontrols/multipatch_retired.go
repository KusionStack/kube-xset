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

	appsv1 "k8s.io/api/apps/v1"
	"k8s.io/apimachinery/pkg/types"
	"kusionstack.io/kube-xset/api"
	xsetpatches "kusionstack.io/kube-xset/patches"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// retiredPatchesOf merges the retired patch annotation written by admission
// with the values already reported in status. The annotation is the transient
// trigger; status keeps the cancellation auditable after convergence.
func retiredPatchesOf(xsetObject api.XSetObject, status *api.MultiPatchRevisionStatus) ([]api.PatchRevision, error) {
	var fromStatus []api.PatchRevision
	if status != nil {
		fromStatus = status.RetiredPatches
	}
	fromAnnotation, err := xsetpatches.ParseRetiredPatches(xsetObject.GetAnnotations()[api.RetiredPatchesAnnotation])
	if err != nil {
		return nil, err
	}
	return xsetpatches.MergeRetiredPatches(fromStatus, fromAnnotation), nil
}

// convergeRetiredPatchReferences rewrites every instance that still records a
// cancelled patch into the vector it would have without that patch. Nothing is
// rolled back: the object keeps running its current payload and only its
// revision reference changes, so the next rebuild drops the retired fields.
func (r *RealSyncControl) convergeRetiredPatchReferences(
	ctx context.Context,
	xsetObject api.XSetObject,
	syncContext *SyncContext,
	plan *api.RevisionPlan,
	identities []multiPatchIdentity,
	retired []api.PatchRevision,
	builder xsetpatches.RevisionBuilder,
	commandPrefix string,
) ([]multiPatchIdentity, error) {
	retiredIDs := xsetpatches.RetiredPatchIDs(retired)
	if len(retiredIDs) == 0 {
		return identities, nil
	}
	base, catalog, err := buildMultiPatchCatalog(plan, syncContext.UpdatedRevision, syncContext.Revisions, builder)
	if err != nil {
		return nil, err
	}
	wrappersByID := make(map[int]*TargetWrapper, len(syncContext.TargetWrappers))
	for _, wrapper := range syncContext.TargetWrappers {
		wrappersByID[wrapper.ID] = wrapper
	}

	// Rebuilding the pre-deletion patch space needs a full synthetic catalog,
	// so it is deferred until a reference actually requires decoding.
	var decodingCatalog *xsetpatches.RevisionCatalog
	decodingCatalogFor := func() (*xsetpatches.RevisionCatalog, error) {
		if decodingCatalog != nil {
			return decodingCatalog, nil
		}
		// Only the newest cancelled entries can still be referenced: the
		// journal itself is capped, so a burst of deletions leaves at most that
		// many vectors in flight while anything older has already converged.
		budget := xsetpatches.DefaultMaxActivePatches - len(plan.ActivePatches)
		extra := retired
		if budget < len(retired) {
			if budget <= 0 {
				extra = nil
			} else {
				extra = retired[len(retired)-budget:]
			}
		}
		decodingCatalog, err = xsetpatches.BuildRevisionCatalog(
			base, syncContext.Revisions, xsetpatches.PlanWithPatches(plan, extra), builder)
		return decodingCatalog, err
	}

	contextChanged := false
	for i := range identities {
		identity := &identities[i]
		if identity.RevisionName == "" {
			continue
		}
		// Labels are authoritative. Only a reference the live catalog cannot
		// resolve still carries a retired patch.
		if _, known := catalog.PatchIDsForRevision(identity.RevisionName); known {
			continue
		}
		decoding, err := decodingCatalogFor()
		if err != nil {
			return nil, err
		}
		// Decode the persisted reference in the patch space that existed before
		// the cancellations, then remap the surviving vector onto the live
		// catalog. Resolving by vector keeps this independent of where a
		// workload nests its template inside the revision payload.
		currentIDs, found := decoding.PatchIDsForRevision(identity.RevisionName)
		if !found {
			// Not ours to explain: execution state reports genuinely unknown
			// revisions with better context.
			continue
		}
		converged, found := catalog.RevisionFor(xsetpatches.ConvergePatchIDs(currentIDs, retiredIDs))
		if !found {
			return nil, fmt.Errorf("converged revision for instance %d after retiring %v is not representable", identity.ID, retiredIDs)
		}

		if wrapper := wrappersByID[identity.ID]; wrapper != nil && !wrapper.PlaceHolder {
			labels, err := r.rewriteInstancePatchVector(ctx, wrapper, converged.Name, commandPrefix, retiredIDs)
			if err != nil {
				return nil, err
			}
			wrapper.SetLabels(labels)
			identity.Labels = labels
		}
		identity.RevisionName = converged.Name
		if detail := syncContext.OwnedIds[identity.ID]; detail != nil {
			r.resourceContextControl.Put(detail, api.EnumRevisionContextDataKey, converged.Name)
			contextChanged = true
		}
	}
	if contextChanged {
		if err := r.resourceContextControl.UpdateToTargetContext(ctx, xsetObject, syncContext.OwnedIds); err != nil {
			return nil, fmt.Errorf("persist converged patch vectors: %w", err)
		}
	}
	return identities, nil
}

// rewriteInstancePatchVector atomically rewrites the revision label and drops
// stale commands for cancelled patches. Command labels are guarded by test
// operations so a concurrent command is never silently discarded.
func (r *RealSyncControl) rewriteInstancePatchVector(
	ctx context.Context,
	target *TargetWrapper,
	revisionName, commandPrefix string,
	retiredIDs []string,
) (map[string]string, error) {
	current := target.GetLabels()
	updated := make(map[string]string, len(current)+1)
	for key, value := range current {
		updated[key] = value
	}
	revisionKey := appsv1.ControllerRevisionHashLabelKey
	operations := make([]map[string]interface{}, 0, 2+2*len(retiredIDs))
	revisionPath := "/metadata/labels/" + escapeJSONPointerToken(revisionKey)
	if previous, exists := current[revisionKey]; exists {
		operations = append(operations,
			map[string]interface{}{"op": "test", "path": revisionPath, "value": previous},
			map[string]interface{}{"op": "replace", "path": revisionPath, "value": revisionName},
		)
	} else {
		operations = append(operations, map[string]interface{}{"op": "add", "path": revisionPath, "value": revisionName})
	}
	updated[revisionKey] = revisionName
	if commandPrefix != "" {
		keys := make([]string, 0, len(retiredIDs))
		for _, id := range retiredIDs {
			key := commandPrefix + id
			if _, exists := current[key]; exists {
				keys = append(keys, key)
			}
		}
		sort.Strings(keys)
		for _, key := range keys {
			path := "/metadata/labels/" + escapeJSONPointerToken(key)
			operations = append(operations,
				map[string]interface{}{"op": "test", "path": path, "value": current[key]},
				map[string]interface{}{"op": "remove", "path": path},
			)
			delete(updated, key)
		}
	}
	raw, err := json.Marshal(operations)
	if err != nil {
		return nil, err
	}
	if err := r.xControl.PatchTarget(ctx, target.Object, client.RawPatch(types.JSONPatchType, raw)); err != nil {
		return nil, fmt.Errorf("rewrite patch vector of %s/%s: %w", target.GetNamespace(), target.GetName(), err)
	}
	return updated, nil
}
