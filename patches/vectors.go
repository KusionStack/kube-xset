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

// ConvergePatchIDs returns the canonical vector after removing the supplied
// IDs. It is used to derive persisted rebuild intent from applied identity.
func ConvergePatchIDs(current, removed []string) []string {
	if len(removed) == 0 {
		return canonicalIDs(current)
	}
	drop := make(map[string]struct{}, len(removed))
	for _, id := range removed {
		drop[id] = struct{}{}
	}
	result := make([]string, 0, len(current))
	for _, id := range canonicalIDs(current) {
		if _, exists := drop[id]; !exists {
			result = append(result, id)
		}
	}
	return result
}
