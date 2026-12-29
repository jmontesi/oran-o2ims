/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"reflect"
)

// decodePatchObject decodes a JSON merge patch object. Null, arrays and
// trailing values are rejected with the supplied error.
func decodePatchObject(raw json.RawMessage, invalid error) (map[string]any, error) {
	var patch map[string]any
	if err := decodeJSON(raw, &patch, false); err != nil || patch == nil {
		return nil, invalid
	}
	return patch, nil
}

// jsonObject converts a stored definition into a JSON object with numbers
// preserved, ready for a merge patch.
func jsonObject(value any) (map[string]any, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, fmt.Errorf("encode definition: %w", err)
	}
	var object map[string]any
	if err := decodeJSON(data, &object, false); err != nil {
		return nil, fmt.Errorf("decode definition: %w", err)
	}
	return object, nil
}

func decodeJSON(data []byte, target any, disallowUnknown bool) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if disallowUnknown {
		decoder.DisallowUnknownFields()
	}
	if err := decoder.Decode(target); err != nil {
		return fmt.Errorf("decode JSON: %w", err)
	}
	if err := decoder.Decode(new(any)); !errors.Is(err, io.EOF) {
		return errors.New("unexpected trailing JSON")
	}
	return nil
}

// cloneJSONObject copies the maps that MergePatchMap mutates. Arrays are
// replaced rather than mutated, so a shallow copy is enough for them.
func cloneJSONObject(object map[string]any) map[string]any {
	clone := make(map[string]any, len(object))
	for key, value := range object {
		switch value := value.(type) {
		case map[string]any:
			clone[key] = cloneJSONObject(value)
		case []any:
			clone[key] = append([]any(nil), value...)
		default:
			clone[key] = value
		}
	}
	return clone
}

// jsonEqual compares JSON values semantically. Numbers compare by value, so
// 1e3 and 1000 are equal, while object keys remain presence-sensitive.
func jsonEqual(a, b any) bool {
	switch av := a.(type) {
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for key, value := range av {
			other, ok := bv[key]
			if !ok || !jsonEqual(value, other) {
				return false
			}
		}
		return true
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !jsonEqual(av[i], bv[i]) {
				return false
			}
		}
		return true
	case json.Number:
		bv, ok := b.(json.Number)
		return ok && jsonNumbersEqual(av, bv)
	default:
		return reflect.DeepEqual(a, b)
	}
}

func jsonNumbersEqual(a, b json.Number) bool {
	ra, okA := new(big.Rat).SetString(a.String())
	rb, okB := new(big.Rat).SetString(b.String())
	if !okA || !okB {
		return a.String() == b.String()
	}
	return ra.Cmp(rb) == 0
}
