package resourcecontexts

import (
	"encoding/json"
	"fmt"
	"sort"
)

// EncodePatchIDs returns the canonical JSON representation used by
// ResourceContext. Empty IDs and duplicates are discarded so equality checks
// remain stable across reconciliations.
func EncodePatchIDs(ids []string) (string, error) {
	canonical := canonicalPatchIDs(ids)
	raw, err := json.Marshal(canonical)
	if err != nil {
		return "", fmt.Errorf("encode patch IDs: %w", err)
	}
	return string(raw), nil
}

// DecodePatchIDs parses and canonicalizes one ResourceContext patch vector.
func DecodePatchIDs(raw string) ([]string, error) {
	if raw == "" {
		return nil, nil
	}
	var ids []string
	if err := json.Unmarshal([]byte(raw), &ids); err != nil {
		return nil, fmt.Errorf("decode patch IDs: %w", err)
	}
	return canonicalPatchIDs(ids), nil
}

func canonicalPatchIDs(ids []string) []string {
	seen := make(map[string]struct{}, len(ids))
	result := make([]string, 0, len(ids))
	for _, id := range ids {
		if id == "" {
			continue
		}
		if _, exists := seen[id]; exists {
			continue
		}
		seen[id] = struct{}{}
		result = append(result, id)
	}
	sort.Strings(result)
	if len(result) == 0 {
		return []string{}
	}
	return result
}
