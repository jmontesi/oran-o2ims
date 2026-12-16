/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package db

import "embed"

// Migrations contains the performance database's versioned SQL files.
//
//go:embed migrations/*.sql
var Migrations embed.FS
