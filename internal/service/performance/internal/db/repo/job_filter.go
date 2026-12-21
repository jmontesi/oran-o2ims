/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package repo

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"

	"github.com/google/uuid"
	"github.com/stephenafamo/bob"
	"github.com/stephenafamo/bob/dialect/psql"

	"github.com/openshift-kni/oran-o2ims/internal/search"
	svcutils "github.com/openshift-kni/oran-o2ims/internal/service/common/utils"
)

// jobFilter uses the shared SOL 013 parser. Only stored API fields can be
// selected here. Derived fields such as measuredResources require inventory.
func jobFilter(tags svcutils.DBTag, filter string) (psql.Expression, error) {
	parser, err := search.NewSelectorParser().SetLogger(slog.Default()).Build()
	if err != nil {
		return psql.Expression{}, fmt.Errorf("build selector parser: %w", err)
	}
	selector, err := parser.Parse(filter)
	if err != nil {
		return psql.Expression{}, fmt.Errorf("parse selector: %w", err)
	}
	conditions := make([]bob.Expression, 0, len(selector.Terms))
	for _, term := range selector.Terms {
		field, err := jobField(tags, term.Path)
		if err != nil {
			return psql.Expression{}, err
		}
		condition, err := compareJobField(field, term)
		if err != nil {
			return psql.Expression{}, err
		}
		conditions = append(conditions, condition)
	}
	return psql.And(conditions...), nil
}

// Bind the entire JSON path as a parameter, including consumer-defined keys.
func jobField(tags svcutils.DBTag, path []string) (psql.Expression, error) {
	definition := psql.Raw("(? #>> ?::text[])", psql.Quote(tags["Definition"]), path)
	switch strings.Join(path, "/") {
	case "performanceMeasurementJobId":
		return psql.Quote(tags["ID"]), nil
	case "state":
		return psql.Quote(tags["State"]), nil
	case "status":
		return psql.Quote(tags["Status"]), nil
	case "preinstalledJob":
		return psql.Quote(tags["Preinstalled"]), nil
	case "collectionInterval":
		return psql.Cast(definition, "bigint"), nil
	case "consumerPerformanceJobId", "resourceScopeCriteria/objectClass",
		"resourceScopeCriteria/clusterResourceId", "resourceScopeCriteria/clusterResourceTypeId",
		"resourceScopeCriteria/nodeClusterId", "resourceScopeCriteria/nodeClusterTypeId",
		"resourceScopeCriteria/resourceId", "resourceScopeCriteria/resourcePoolId", "resourceScopeCriteria/resourceTypeId":
		return definition, nil
	}
	if path[0] == "extensions" && len(path) > 1 {
		// Keep JSON numbers as numbers so a range comparison treats 10 as greater than 9.
		return psql.Raw("(? #> ?::text[])", psql.Quote(tags["Definition"]), path), nil
	}
	if path[0] == "measurementSelectionCriteria" && len(path) == 2 {
		return definition, nil
	}
	return psql.Expression{}, fmt.Errorf("unsupported job field %q", strings.Join(path, "/"))
}

func compareJobField(field psql.Expression, term *search.Term) (psql.Expression, error) {
	op := term.Operator
	multiple := op == search.In || op == search.Nin || op == search.Cont || op == search.Ncont
	if len(term.Values) == 0 || (!multiple && len(term.Values) != 1) {
		return psql.Expression{}, fmt.Errorf("wrong number of values for %s", op)
	}
	args := make([]bob.Expression, len(term.Values))
	for i, value := range term.Values {
		// The shared selector parser returns strings for all filter values.
		arg, err := jobFilterArgument(field, term.Path[0], op, value.(string))
		if err != nil {
			return psql.Expression{}, fmt.Errorf("invalid filter on %s: %w", term.Path[0], err)
		}
		args[i] = arg
	}

	switch op {
	case search.Eq:
		return field.EQ(args[0]), nil
	case search.Neq:
		return field.NE(args[0]), nil
	case search.In:
		return field.In(args...), nil
	case search.Nin:
		return field.NotIn(args...), nil
	case search.Cont:
		return psql.Or(args...), nil
	case search.Ncont:
		return psql.Not(psql.Or(args...)), nil
	case search.Gt:
		return field.GT(args[0]), nil
	case search.Gte:
		return field.GTE(args[0]), nil
	case search.Lt:
		return field.LT(args[0]), nil
	case search.Lte:
		return field.LTE(args[0]), nil
	default:
		return psql.Expression{}, fmt.Errorf("unsupported operator %s", op)
	}
}

func jobFilterArgument(field psql.Expression, name string, op search.Operator, text string) (psql.Expression, error) {
	if op == search.Cont || op == search.Ncont {
		switch name {
		case "performanceMeasurementJobId", "collectionInterval", "preinstalledJob":
			return psql.Expression{}, fmt.Errorf("%s requires a string field", op)
		case "extensions":
			field = psql.Raw("(? #>> '{}')", field)
		}
		return psql.Raw("strpos(?, ?) > 0", field, text), nil
	}

	var value any = text
	var err error
	switch name {
	case "performanceMeasurementJobId":
		value, err = uuid.Parse(text)
	case "collectionInterval":
		value, err = strconv.ParseInt(text, 10, 64)
	case "preinstalledJob":
		if op != search.Eq && op != search.Neq && op != search.In && op != search.Nin {
			return psql.Expression{}, fmt.Errorf("unsupported boolean operator %s", op)
		}
		value, err = strconv.ParseBool(text)
	case "extensions":
		return extensionValue(field, text), nil
	}
	if err != nil {
		return psql.Expression{}, fmt.Errorf("invalid value: %w", err)
	}
	return psql.Arg(value), nil
}

// A selector value is text. Match the type at the JSON path so a string
// such as "100" keeps string ordering while a numeric 100 uses numeric ordering.
func extensionValue(field psql.Expression, text string) psql.Expression {
	if json.Valid([]byte(text)) && (text[0] == '-' || (text[0] >= '0' && text[0] <= '9')) {
		return psql.Raw("CASE jsonb_typeof(?) WHEN 'number' THEN ?::text::jsonb ELSE to_jsonb(?::text) END", field, text, text)
	}
	if text == "true" || text == "false" {
		return psql.Raw("CASE jsonb_typeof(?) WHEN 'boolean' THEN ?::text::jsonb ELSE to_jsonb(?::text) END", field, text, text)
	}
	return psql.Raw("to_jsonb(?::text)", text)
}
