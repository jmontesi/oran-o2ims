/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"encoding/base64"
	"errors"

	"github.com/google/uuid"
)

const pageSize = 100

// ErrInvalidPageMarker indicates a continuation marker that is not a
// base64-encoded UUID.
var ErrInvalidPageMarker = errors.New("invalid page marker")

func encodePageMarker(id uuid.UUID) string {
	return base64.RawURLEncoding.EncodeToString(id[:])
}

func decodePageMarker(marker string) (uuid.UUID, error) {
	if len(marker) != base64.RawURLEncoding.EncodedLen(len(uuid.UUID{})) {
		return uuid.Nil, ErrInvalidPageMarker
	}
	cursor, err := base64.RawURLEncoding.Strict().DecodeString(marker)
	if err != nil || len(cursor) != len(uuid.UUID{}) {
		return uuid.Nil, ErrInvalidPageMarker
	}
	return uuid.UUID(cursor), nil
}
