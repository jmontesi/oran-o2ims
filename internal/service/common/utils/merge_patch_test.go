/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package utils

import (
	"reflect"
	"testing"
)

func TestMergePatchMap(t *testing.T) {
	for _, tc := range []struct {
		name    string
		current map[string]any
		patch   map[string]any
		want    map[string]any
	}{
		{
			name:    "nested merge preserves omitted keys",
			current: map[string]any{"site": map[string]any{"name": "east", "rack": "A"}},
			patch:   map[string]any{"site": map[string]any{"rack": "B"}},
			want:    map[string]any{"site": map[string]any{"name": "east", "rack": "B"}},
		},
		{
			name:    "null deletes only the specified key",
			current: map[string]any{"name": "east", "rack": "A"},
			patch:   map[string]any{"rack": nil},
			want:    map[string]any{"name": "east"},
		},
		{
			name:    "list replaces the entire previous list",
			current: map[string]any{"racks": []any{"A", "B"}},
			patch:   map[string]any{"racks": []any{"C"}},
			want:    map[string]any{"racks": []any{"C"}},
		},
		{
			name:    "merge into a nil map creates an object",
			current: nil,
			patch:   map[string]any{"name": "east"},
			want:    map[string]any{"name": "east"},
		},
		{
			name:    "nil patch clears the whole map",
			current: map[string]any{"name": "east"},
			patch:   nil,
			want:    nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := MergePatchMap(tc.current, tc.patch)
			if !reflect.DeepEqual(got, tc.want) {
				t.Errorf("MergePatchMap() = %#v, want %#v", got, tc.want)
			}
		})
	}
}
