/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package serviceconfig

import (
	"bytes"
	"encoding/json"
	"fmt"
)

// Extensions preserves JSON numbers when reading settings for a later merge patch.
type Extensions map[string]any

func (e *Extensions) UnmarshalJSON(data []byte) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := decoder.Decode((*map[string]any)(e)); err != nil {
		return fmt.Errorf("decode performance configuration extensions: %w", err)
	}
	return nil
}
