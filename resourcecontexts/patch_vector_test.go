package resourcecontexts

import (
	"reflect"
	"testing"

	"kusionstack.io/kube-xset/api"
)

func TestEncodeDecodePatchIDsCanonicalRoundTrip(t *testing.T) {
	raw, err := EncodePatchIDs([]string{"p2", "p1", "p2", ""})
	if err != nil {
		t.Fatalf("EncodePatchIDs() error = %v", err)
	}
	if raw != `["p1","p2"]` {
		t.Fatalf("EncodePatchIDs() = %q, want canonical JSON", raw)
	}

	ids, err := DecodePatchIDs(raw)
	if err != nil {
		t.Fatalf("DecodePatchIDs() error = %v", err)
	}
	if want := []string{"p1", "p2"}; !reflect.DeepEqual(ids, want) {
		t.Fatalf("DecodePatchIDs() = %#v, want %#v", ids, want)
	}
}

func TestDecodePatchIDsRejectsMalformedContextData(t *testing.T) {
	for _, raw := range []string{`{}`, `["p1",1]`, `not-json`} {
		if _, err := DecodePatchIDs(raw); err == nil {
			t.Fatalf("DecodePatchIDs(%q) error = nil, want malformed data rejected", raw)
		}
	}
}

func TestDefaultResourceContextKeysIncludePatchIntentState(t *testing.T) {
	want := map[api.ResourceContextKeyEnum]string{
		api.EnumAppliedPatchIDsContextDataKey:     "AppliedPatchIDs",
		api.EnumDesiredPatchIDsContextDataKey:     "DesiredPatchIDs",
		api.EnumPatchUpdateDeferredContextDataKey: "PatchUpdateDeferred",
	}
	for key, value := range want {
		if got := defaultResourceContextKeys[key]; got != value {
			t.Fatalf("defaultResourceContextKeys[%v] = %q, want %q", key, got, value)
		}
	}
}
