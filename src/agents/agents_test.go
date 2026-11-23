package agents

import (
	"testing"

	"p3/proto"
)

func TestNewRejectsBadCatalogs(t *testing.T) {
	for name, c := range map[string]Catalog{
		"no requests":     {Stock: map[proto.ResourceID]int{"a": 1}},
		"no options":      {Stock: map[proto.ResourceID]int{"a": 1}, Requests: map[string][]proto.ResourceID{"any": {}}},
		"option no stock": {Stock: map[proto.ResourceID]int{"a": 1}, Requests: map[string][]proto.ResourceID{"any": {"a", "b"}}},
	} {
		if _, err := New("x", 1, c); err == nil {
			t.Errorf("%s: New succeeded, want an error", name)
		}
	}
}
