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
	"github.com/stephenafamo/bob/dialect/psql/sm"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

const OutboxMaxAge = 24 * time.Hour

const (
	// OutboxClaimLease is how long a claimed report stays reserved for one
	// delivery worker before another worker may take it over.
	OutboxClaimLease = 5 * time.Minute
	// OutboxClaimBatchSize bounds the number of reports claimed in one batch.
	OutboxClaimBatchSize = 100
)

// OutboxChannel is the PostgreSQL notification channel that wakes report
// delivery after an enqueue commits.
const OutboxChannel = "performance_report_queued"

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

// outboxClaimColumns extends the delivery columns with the lease metadata
// needed by claim queries. Ordinary outbox reads keep using outboxColumns.
func outboxClaimColumns() []any {
	tags := svcutils.GetAllDBTagsFromStruct(models.OutboxEntry{})
	return []any{
		tags["ID"], tags["SequenceID"], tags["SubscriptionID"], tags["Report"], tags["CreatedAt"],
		tags["ClaimedBy"], tags["ClaimExpiresAt"],
	}
}

func readClaimedOutboxEntry(row pgx.CollectableRow) (models.OutboxEntry, error) {
	var entry models.OutboxEntry
	var report []byte
	if err := row.Scan(
		&entry.ID, &entry.SequenceID, &entry.SubscriptionID, &report, &entry.CreatedAt,
		&entry.ClaimedBy, &entry.ClaimExpiresAt,
	); err != nil {
		return entry, fmt.Errorf("scan claimed outbox entry: %w", err)
	}
	if err := decodeJSON(report, &entry.Report, false); err != nil {
		return entry, fmt.Errorf("decode outbox report: %w", err)
	}
	return entry, nil
}

// EnqueueReport stores one addressed report and notifies listeners in the same
// statement. The database assigns its ID, sequence and creation time. The
// subscription ID comes from the report and is also stored in the address
// column, and the foreign key requires that subscription to exist. Therefore
// every row is addressed; deleting the subscription removes its rows through
// ON DELETE CASCADE.
//
// The advisory lock serializes enqueue with acknowledgment for the
// subscription. pg_notify is transactional, so a rolled-back enqueue emits no
// notification.
func (r *PerformanceRepository) EnqueueReport(ctx context.Context, report pm.PerformanceMeasurementReport) error {
	if report.PerformanceSubscriptionId == uuid.Nil {
		return ErrInvalidReport
	}
	const query = `
WITH lock AS (
    SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))
), inserted AS (
    INSERT INTO notification_outbox (subscription_id, report)
    SELECT $1::uuid, $2 FROM lock
    RETURNING id
)
SELECT pg_notify($3, id::text) FROM inserted`
	if _, err := r.Db.Exec(ctx, query, report.PerformanceSubscriptionId, report, OutboxChannel); err != nil {
		return fmt.Errorf("enqueue report: %w", err)
	}
	return nil
}

// PendingReports returns all addressed reports in delivery order.
//
// This read is unbounded and retained for diagnostics and tests. Production
// recovery uses the bounded ClaimPendingReports path.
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

// claimPendingReportsQuery selects the oldest pending report per subscription
// whose claim is free or expired. FOR UPDATE SKIP LOCKED lets competing
// delivery workers claim disjoint batches without waiting on each other.
func claimPendingReportsQuery(ctx context.Context, limit int) (string, []any, error) {
	entry := models.OutboxEntry{}
	query := psql.Select(
		sm.Columns(outboxClaimColumns()...),
		sm.From(psql.Quote(entry.TableName())).As("o"),
		sm.Where(psql.Raw(`(o.claimed_by IS NULL OR o.claim_expires_at < CURRENT_TIMESTAMP)
			AND o.created_at >= CURRENT_TIMESTAMP - make_interval(secs => ?::float8)
			AND NOT EXISTS (
				SELECT 1 FROM notification_outbox earlier
				WHERE earlier.subscription_id = o.subscription_id
				  AND earlier.sequence_id < o.sequence_id
			)`, OutboxMaxAge.Seconds())),
		sm.OrderBy(psql.Quote("o", "sequence_id")).Asc(),
		sm.Limit(psql.Arg(limit)),
		sm.ForUpdate().SkipLocked(),
	)
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return "", nil, fmt.Errorf("build claim pending reports query: %w", err)
	}
	return sql, args, nil
}

// ClaimPendingReports leases up to limit reports for claimerID and returns
// them in delivery order. A subscription contributes at most its oldest
// pending report, and only when no earlier report is still pending. The claim
// expires after OutboxClaimLease so an abandoned delivery can be retried.
func (r *PerformanceRepository) ClaimPendingReports(
	ctx context.Context, claimerID uuid.UUID, limit int,
) ([]models.OutboxEntry, error) {
	if limit <= 0 {
		return nil, nil
	}
	sql, args, err := claimPendingReportsQuery(ctx, limit)
	if err != nil {
		return nil, err
	}

	var entries []models.OutboxEntry
	if err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, sql, args...)
		if err != nil {
			return fmt.Errorf("query claimable reports: %w", err)
		}
		entries, err = pgx.CollectRows(rows, readClaimedOutboxEntry)
		if err != nil {
			return fmt.Errorf("read claimable reports: %w", err)
		}
		if len(entries) == 0 {
			return nil
		}

		var expiresAt time.Time
		if err := tx.QueryRow(ctx,
			"SELECT CURRENT_TIMESTAMP + make_interval(secs => $1::float8)",
			OutboxClaimLease.Seconds()).Scan(&expiresAt); err != nil {
			return fmt.Errorf("read database lease expiry: %w", err)
		}
		ids := make([]uuid.UUID, len(entries))
		for i := range entries {
			entryExpiry := expiresAt
			entries[i].ClaimedBy = &claimerID
			entries[i].ClaimExpiresAt = &entryExpiry
			ids[i] = entries[i].ID
		}
		if _, err := tx.Exec(ctx,
			`UPDATE notification_outbox
			 SET claimed_by = $1, claim_expires_at = $2
			 WHERE id = ANY($3::uuid[])`,
			claimerID, expiresAt, ids); err != nil {
			return fmt.Errorf("mark reports claimed: %w", err)
		}
		return nil
	}); err != nil {
		return nil, fmt.Errorf("claim pending reports: %w", err)
	}
	return entries, nil
}

// ReleaseReportClaim clears the lease on reportID when claimerID holds it.
// Releasing a report claimed by someone else, or already released, is a
// successful no-op.
func (r *PerformanceRepository) ReleaseReportClaim(
	ctx context.Context, claimerID, reportID uuid.UUID,
) error {
	if _, err := r.Db.Exec(ctx,
		`UPDATE notification_outbox
		 SET claimed_by = NULL, claim_expires_at = NULL
		 WHERE id = $1 AND claimed_by = $2`,
		reportID, claimerID); err != nil {
		return fmt.Errorf("release report claim: %w", err)
	}
	return nil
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

// LockSubscriptionReports serializes enqueue and acknowledgment for one
// subscription. The lock is held until the surrounding transaction ends.
func (r *PerformanceRepository) LockSubscriptionReports(ctx context.Context, subscriptionID uuid.UUID) error {
	return lockSubscriptionReports(ctx, r.Db, subscriptionID)
}

func lockSubscriptionReports(ctx context.Context, db svcutils.DBQuery, subscriptionID uuid.UUID) error {
	_, err := db.Exec(ctx,
		"SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))", subscriptionID.String())
	if err != nil {
		return fmt.Errorf("lock subscription reports: %w", err)
	}
	return nil
}

// GetOutboxEntry returns one addressed report.
func (r *PerformanceRepository) GetOutboxEntry(ctx context.Context, notificationID uuid.UUID) (models.OutboxEntry, error) {
	entry := models.OutboxEntry{}
	query := psql.Select(
		sm.Columns(outboxColumns()...),
		sm.From(entry.TableName()),
		sm.Where(psql.Quote("id").EQ(psql.Arg(notificationID))),
	)
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return entry, fmt.Errorf("build outbox entry query: %w", err)
	}
	rows, err := r.Db.Query(ctx, sql, args...)
	if err != nil {
		return entry, fmt.Errorf("query outbox entry: %w", err)
	}
	entry, err = pgx.CollectExactlyOneRow(rows, readOutboxEntry)
	if errors.Is(err, pgx.ErrNoRows) {
		return entry, svcutils.ErrNotFound
	}
	if err != nil {
		return entry, fmt.Errorf("read outbox entry: %w", err)
	}
	return entry, nil
}

// HasEarlierPending reports whether the subscription has a pending report with
// a lower sequence than sequenceID.
func (r *PerformanceRepository) HasEarlierPending(ctx context.Context, subscriptionID uuid.UUID, sequenceID int) (bool, error) {
	var earlier bool
	if err := r.Db.QueryRow(ctx,
		`SELECT EXISTS (
			SELECT 1 FROM notification_outbox
			WHERE subscription_id = $1 AND sequence_id < $2
		)`, subscriptionID, sequenceID).Scan(&earlier); err != nil {
		return false, fmt.Errorf("check earlier reports: %w", err)
	}
	return earlier, nil
}

// AcknowledgeReport atomically removes a delivered report and advances its
// subscription cursor. A later report cannot skip an earlier pending one.
func (r *PerformanceRepository) AcknowledgeReport(ctx context.Context, notificationID uuid.UUID) error {
	return r.InTransaction(ctx, func(tx TransactionRepository) error {
		entry, err := tx.GetOutboxEntry(ctx, notificationID)
		if err != nil {
			return fmt.Errorf("get outbox entry: %w", err)
		}
		if err := tx.LockSubscriptionReports(ctx, entry.SubscriptionID); err != nil {
			return fmt.Errorf("lock subscription reports: %w", err)
		}
		if err := tx.DeleteReport(ctx, notificationID); err != nil {
			return fmt.Errorf("delete acknowledged report: %w", err)
		}
		earlier, err := tx.HasEarlierPending(ctx, entry.SubscriptionID, entry.SequenceID)
		if err != nil {
			return fmt.Errorf("check earlier reports: %w", err)
		}
		if earlier {
			return ErrOutOfOrderAcknowledgment
		}
		return tx.AdvanceSubscriptionCursor(ctx, entry.SubscriptionID, entry.SequenceID)
	})
}

// ExpireReports deletes reports older than OutboxMaxAge without advancing any
// subscription cursor. A report with a live claim is still being delivered, so
// it is retained until its lease expires. Scheduling belongs to the
// delivery/recovery loop.
func (r *PerformanceRepository) ExpireReports(ctx context.Context) (int64, error) {
	tag, err := r.Db.Exec(ctx,
		`DELETE FROM notification_outbox
		 WHERE created_at < CURRENT_TIMESTAMP - make_interval(secs => $1::float8)
		   AND (claimed_by IS NULL OR claim_expires_at < CURRENT_TIMESTAMP)`,
		OutboxMaxAge.Seconds())
	if err != nil {
		return 0, fmt.Errorf("expire reports: %w", err)
	}
	return tag.RowsAffected(), nil
}
