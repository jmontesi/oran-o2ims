/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package utils

// MergePatchMap applies a JSON merge patch to current in place and returns the resulting map.
// A nil patch clears the map. A nil value in an object removes that key.
func MergePatchMap(current, patch map[string]any) map[string]any {
	if patch == nil {
		return nil
	}
	if current == nil {
		current = make(map[string]any)
	}
	for key, value := range patch {
		switch value := value.(type) {
		case nil:
			delete(current, key)
		case map[string]any:
			child, _ := current[key].(map[string]any)
			current[key] = MergePatchMap(child, value)
		default:
			current[key] = value
		}
	}
	return current
}
