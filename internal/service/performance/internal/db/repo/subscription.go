/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/stephenafamo/bob"
	"github.com/stephenafamo/bob/dialect/psql"
	"github.com/stephenafamo/bob/dialect/psql/im"
	"github.com/stephenafamo/bob/dialect/psql/sm"
	"github.com/stephenafamo/bob/dialect/psql/um"

	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
	pm "github.com/openshift-kni/oran-o2ims/internal/service/performance/api/generated"
	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/db/models"
)

var (
	// ErrInvalidSubscription indicates a subscription definition that cannot be stored.
	ErrInvalidSubscription = errors.New("subscription requires an ID, callback, NOTIFICATION delivery, a reporting frequency and at least one criterion")
	// ErrInvalidSubscriptionFilter indicates filters were sent to the repository.
	ErrInvalidSubscriptionFilter = errors.New("subscription filters must be applied by the management layer")
)

// subscriptionColumns keeps the column order aligned with readSubscription.
func subscriptionColumns() []any {
	tags := svcutils.GetAllDBTagsFromStruct(models.PerformanceSubscription{})
	return []any{tags["ID"], tags["Version"], tags["Definition"], tags["EventCursor"]}
}

// readSubscription scans a row and decodes its JSON definition with numbers
// preserved.
func readSubscription(row pgx.CollectableRow) (models.PerformanceSubscription, error) {
	var sub models.PerformanceSubscription
	var definition []byte
	if err := row.Scan(&sub.ID, &sub.Version, &definition, &sub.EventCursor); err != nil {
		return sub, fmt.Errorf("scan subscription: %w", err)
	}
	if err := decodeJSON(definition, &sub.Definition, false); err != nil {
		return sub, fmt.Errorf("decode subscription definition: %w", err)
	}
	return sub, nil
}

func (r *PerformanceRepository) querySubscriptionRows(ctx context.Context, query bob.Query) (pgx.Rows, error) {
	sql, args, err := bob.Build(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("build subscription query: %w", err)
	}
	rows, err := r.Db.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("query subscription: %w", err)
	}
	return rows, nil
}

func (r *PerformanceRepository) querySubscription(ctx context.Context, query bob.Query) (*models.PerformanceSubscription, error) {
	rows, err := r.querySubscriptionRows(ctx, query)
	if err != nil {
		return nil, err
	}
	sub, err := pgx.CollectExactlyOneRow(rows, readSubscription)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, svcutils.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read subscription: %w", err)
	}
	return &sub, nil
}

func (r *PerformanceRepository) getSubscriptionForUpdate(ctx context.Context, id uuid.UUID) (*models.PerformanceSubscription, error) {
	sub := models.PerformanceSubscription{}
	return r.querySubscription(ctx, psql.Select(
		sm.Columns(subscriptionColumns()...),
		sm.From(sub.TableName()),
		sm.Where(psql.Quote(sub.PrimaryKey()).EQ(psql.Arg(id))),
		sm.ForUpdate(),
	))
}

func validateSubscriptionDefinition(def pm.PerformanceSubscriptionData) error {
	if strings.TrimSpace(def.Callback) == "" || def.ReportDeliveryMechanism != pm.NOTIFICATION {
		return ErrInvalidSubscription
	}
	frequency := def.MeasurementReportingFrequency
	if !frequency.SubscriptionMode.Valid() {
		return ErrInvalidSubscription
	}
	if frequency.ReportInterval != nil && *frequency.ReportInterval < 1 {
		return ErrInvalidSubscription
	}
	if frequency.HeartbeatInterval != nil && *frequency.HeartbeatInterval < 1 {
		return ErrInvalidSubscription
	}
	criteria := def.SubscriptionCriteria
	if !hasCriterion(criteria.JobCriteria) && !hasCriterion(criteria.ResourceTypeCriteria) &&
		!hasCriterion(criteria.ResourceCriteria) && !hasCriterion(criteria.MeasurementCriteria) {
		return ErrInvalidSubscription
	}
	return nil
}

func hasCriterion[T any](values *[]T) bool {
	return values != nil && len(*values) > 0
}

// CreateSubscription preserves the caller-assigned UUID. The database assigns
// version 1 and cursor 0.
func (r *PerformanceRepository) CreateSubscription(ctx context.Context, sub models.PerformanceSubscription) (*models.PerformanceSubscription, error) {
	if sub.ID == uuid.Nil {
		return nil, ErrInvalidSubscription
	}
	if err := validateSubscriptionDefinition(sub.Definition); err != nil {
		return nil, err
	}
	fields := svcutils.GetNonNilDBTagsFromStruct(sub)
	delete(fields, "Version")
	delete(fields, "EventCursor")
	columns, values := svcutils.GetColumnsAndValues(sub, fields)
	return r.querySubscription(ctx, psql.Insert(
		im.Into(sub.TableName(), columns...),
		im.Values(psql.Arg(values...)),
		im.Returning(subscriptionColumns()...),
	))
}

// GetSubscription looks up a subscription by its IMS-assigned UUID.
func (r *PerformanceRepository) GetSubscription(ctx context.Context, id uuid.UUID) (*models.PerformanceSubscription, error) {
	sub := models.PerformanceSubscription{}
	return r.querySubscription(ctx, psql.Select(
		sm.Columns(subscriptionColumns()...),
		sm.From(sub.TableName()),
		sm.Where(psql.Quote(sub.PrimaryKey()).EQ(psql.Arg(id))),
	))
}

// ListSubscriptions returns subscriptions in ascending UUID order. Management
// applies filters to the combined results.
func (r *PerformanceRepository) ListSubscriptions(ctx context.Context, request PageRequest) (Page[models.PerformanceSubscription], error) {
	var page Page[models.PerformanceSubscription]
	if request.Filter != "" {
		return page, ErrInvalidSubscriptionFilter
	}
	sub := models.PerformanceSubscription{}
	id := psql.Quote(sub.PrimaryKey())
	query := psql.Select(sm.Columns(subscriptionColumns()...), sm.From(sub.TableName()),
		sm.OrderBy(id).Asc(), sm.Limit(pageSize+1))
	if request.Next != "" {
		cursor, err := decodePageMarker(request.Next)
		if err != nil {
			return page, err
		}
		query.Apply(sm.Where(id.GT(psql.Arg(cursor))))
	}
	rows, err := r.querySubscriptionRows(ctx, query)
	if err != nil {
		return page, err
	}
	page.Items, err = pgx.CollectRows(rows, readSubscription)
	if err != nil {
		return page, fmt.Errorf("list subscriptions: %w", err)
	}
	if len(page.Items) > pageSize {
		page.Items = page.Items[:pageSize]
		page.Next = encodePageMarker(page.Items[pageSize-1].ID)
	}
	return page, nil
}

// DeleteSubscription removes a subscription and, through the foreign key, its
// own queued reports. Other subscriptions are unaffected.
func (r *PerformanceRepository) DeleteSubscription(ctx context.Context, id uuid.UUID, expectedVersions ...int64) error {
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		locked := PerformanceRepository{Db: tx}
		current, err := locked.getSubscriptionForUpdate(ctx, id)
		if err != nil {
			return err
		}
		if len(expectedVersions) > 0 && !containsVersion(expectedVersions, current.Version) {
			return ErrPreconditionFailed
		}
		_, err = svcutils.Delete[models.PerformanceSubscription](ctx, tx, psql.Quote(current.PrimaryKey()).EQ(psql.Arg(id)))
		return err
	})
	if err != nil {
		return fmt.Errorf("delete subscription: %w", err)
	}
	return nil
}

// UpdateSubscription replaces the definition and increments the version. The
// delivery cursor is not part of the update.
func (r *PerformanceRepository) UpdateSubscription(ctx context.Context, sub models.PerformanceSubscription, expectedVersions ...int64) (*models.PerformanceSubscription, error) {
	if err := validateSubscriptionDefinition(sub.Definition); err != nil {
		return nil, err
	}
	var updated *models.PerformanceSubscription
	err := pgx.BeginFunc(ctx, r.Db, func(tx pgx.Tx) error {
		locked := PerformanceRepository{Db: tx}
		current, err := locked.getSubscriptionForUpdate(ctx, sub.ID)
		if err != nil {
			return err
		}
		if len(expectedVersions) > 0 && !containsVersion(expectedVersions, current.Version) {
			return ErrPreconditionFailed
		}
		updated, err = locked.updateSubscriptionDefinition(ctx, sub.ID, sub.Definition)
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("update subscription: %w", err)
	}
	return updated, nil
}

func (r *PerformanceRepository) updateSubscriptionDefinition(ctx context.Context, id uuid.UUID, definition pm.PerformanceSubscriptionData) (*models.PerformanceSubscription, error) {
	sub := models.PerformanceSubscription{}
	tags := svcutils.GetAllDBTagsFromStruct(models.PerformanceSubscription{})
	return r.querySubscription(ctx, psql.Update(
		um.Table(sub.TableName()),
		um.SetCol(tags["Definition"]).ToArg(definition),
		um.SetCol(tags["Version"]).To(psql.Quote(tags["Version"]).Plus(psql.Arg(1))),
		um.Where(psql.Quote(sub.PrimaryKey()).EQ(psql.Arg(id))),
		um.Returning(subscriptionColumns()...),
	))
}

// AdvanceSubscriptionCursor records delivery progress without touching the
// definition or version. GREATEST keeps a late acknowledgment from moving the
// cursor backward.
func (r *PerformanceRepository) AdvanceSubscriptionCursor(ctx context.Context, id uuid.UUID, sequenceID int) error {
	sub := models.PerformanceSubscription{}
	query := psql.Update(
		um.Table(sub.TableName()),
		um.SetCol("event_cursor").To(psql.Raw("GREATEST(event_cursor, ?)", psql.Arg(sequenceID))),
		um.Where(psql.Quote(sub.PrimaryKey()).EQ(psql.Arg(id))),
	)
	sql, args, err := query.Build(ctx)
	if err != nil {
		return fmt.Errorf("build advance subscription cursor query: %w", err)
	}
	tag, err := r.Db.Exec(ctx, sql, args...)
	if err != nil {
		return fmt.Errorf("advance subscription cursor: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return svcutils.ErrNotFound
	}
	return nil
}
