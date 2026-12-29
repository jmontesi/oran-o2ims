/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/im"
	"github.com/stephenafamo/bob/dialect/psql/sm"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

const OutboxMaxAge = 24 * time.Hour

var (
	// ErrInvalidReport indicates a report that cannot be addressed to a subscription.
	ErrInvalidReport = errors.New("report requires a subscription ID")
	// ErrOutOfOrderAcknowledgment indicates a later report was acknowledged while
	// an earlier report for the same subscription is still pending.
	ErrOutOfOrderAcknowledgment = errors.New("earlier reports are pending for the subscription")
)

func outboxColumns() []any {
	tags := svcutils.GetAllDBTagsFromStruct(models.OutboxEntry{})
	return []any{tags["ID"], tags["SequenceID"], tags["SubscriptionID"], tags["Report"], tags["CreatedAt"]}
}

func readOutboxEntry(row pgx.CollectableRow) (models.OutboxEntry, error) {
	var entry models.OutboxEntry
	var report []byte
	if err := row.Scan(&entry.ID, &entry.SequenceID, &entry.SubscriptionID, &report, &entry.CreatedAt); err != nil {
		return entry, fmt.Errorf("scan outbox entry: %w", err)
	}
	if err := decodeJSON(report, &entry.Report, false); err != nil {
		return entry, fmt.Errorf("decode outbox report: %w", err)
	}
	return entry, nil
}

// EnqueueReport stores one addressed report. The database assigns its ID,
// sequence and creation time.
func (r *PerformanceRepository) EnqueueReport(ctx context.Context, report pm.PerformanceMeasurementReport) error {
	if report.PerformanceSubscriptionId == uuid.Nil {
		return ErrInvalidReport
	}
	entry := models.OutboxEntry{}
	query := psql.Insert(
		im.Into(entry.TableName(), "subscription_id", "report"),
		im.Values(psql.Arg(report.PerformanceSubscriptionId, report)),
	)
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return fmt.Errorf("build enqueue report query: %w", err)
	}
	if _, err := r.Db.Exec(ctx, sql, args...); err != nil {
		return fmt.Errorf("enqueue report: %w", err)
	}
	return nil
}

// PendingReports returns all addressed reports in delivery order.
func (r *PerformanceRepository) PendingReports(ctx context.Context) ([]models.OutboxEntry, error) {
	entry := models.OutboxEntry{}
	query := psql.Select(
		sm.Columns(outboxColumns()...),
		sm.From(entry.TableName()),
		sm.OrderBy(psql.Quote("sequence_id")).Asc(),
	)
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("build pending reports query: %w", err)
	}
	rows, err := r.Db.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("query pending reports: %w", err)
	}
	entries, err := pgx.CollectRows(rows, readOutboxEntry)
	if err != nil {
		return nil, fmt.Errorf("read pending reports: %w", err)
	}
	return entries, nil
}

// DeleteReport removes one addressed report.
func (r *PerformanceRepository) DeleteReport(ctx context.Context, notificationID uuid.UUID) error {
	deleted, err := svcutils.Delete[models.OutboxEntry](ctx, r.Db,
		psql.Quote("id").EQ(psql.Arg(notificationID)))
	if err != nil {
		return fmt.Errorf("delete report: %w", err)
	}
	if deleted == 0 {
		return svcutils.ErrNotFound
	}
	return nil
}

// AcknowledgeReport atomically removes a delivered report and advances its
// subscription cursor. A later report cannot skip an earlier pending one.
func (r *PerformanceRepository) AcknowledgeReport(ctx context.Context, notificationID uuid.UUID) error {
	return r.InTransaction(ctx, func(tx TransactionRepository) error {
		return tx.acknowledgeReport(ctx, notificationID)
	})
}

func (r *PerformanceRepository) acknowledgeReport(ctx context.Context, notificationID uuid.UUID) error {
	var subscriptionID uuid.UUID
	var sequenceID int
	err := r.Db.QueryRow(ctx,
		"DELETE FROM notification_outbox WHERE id = $1 RETURNING subscription_id, sequence_id",
		notificationID).Scan(&subscriptionID, &sequenceID)
	if errors.Is(err, pgx.ErrNoRows) {
		return svcutils.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("delete acknowledged report: %w", err)
	}

	var earlier bool
	if err := r.Db.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM notification_outbox
			WHERE subscription_id = $1 AND sequence_id < $2
		)`, subscriptionID, sequenceID).Scan(&earlier); err != nil {
		return fmt.Errorf("check earlier reports: %w", err)
	}
	if earlier {
		return ErrOutOfOrderAcknowledgment
	}

	return r.AdvanceSubscriptionCursor(ctx, subscriptionID, sequenceID)
}

// ExpireReports deletes reports older than OutboxMaxAge without advancing any
// subscription cursor. Scheduling belongs to the delivery/recovery loop.
func (r *PerformanceRepository) ExpireReports(ctx context.Context) (int64, error) {
	cutoff := time.Now().UTC().Add(-OutboxMaxAge)
	tag, err := r.Db.Exec(ctx, "DELETE FROM notification_outbox WHERE created_at < $1", cutoff)
	if err != nil {
		return 0, fmt.Errorf("expire reports: %w", err)
	}
	return tag.RowsAffected(), nil
}
