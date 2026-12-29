/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// InTransaction runs fn with a repository bound to one database transaction.
// Returning an error rolls back every change made through that repository.
func (r *PerformanceRepository) InTransaction(ctx context.Context, fn func(TransactionRepository) error) error {
	if err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		return fn(&PerformanceRepository{Db: tx})
	}); err != nil {
		return fmt.Errorf("in transaction: %w", err)
	}
	return nil
}
