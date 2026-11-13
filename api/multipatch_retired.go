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

package api

// RetiredPatchesAnnotation carries the journal entries deleted by an update.
//
// Deleting a patch from ActivePatches means "cancel this patch without rolling
// back the instances that already carry it". The plan itself no longer contains
// the entry, so the retired payload is passed out-of-band: admission serializes
// the removed PatchRevision list into this annotation and the sync control uses
// it to rewrite instance vectors from `current - retired`.
const RetiredPatchesAnnotation = "xset.kusionstack.io/retired-patches"
