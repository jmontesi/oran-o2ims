/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package resolver

import (
	"errors"
	"fmt"
	"maps"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/openshift-kni/oran-o2ims/internal/service/performance/internal/pmdictionary"
)

// DefaultForwardInterval is ACM Observability's default metrics forwarding interval.
const DefaultForwardInterval = 5 * time.Minute

// minCounterWindow is the catalog's floor for counterWindow.
const minCounterWindow = 5 * time.Minute

var (
	// ErrUnsupported means the mapping needs a translation step this MVP doesn't implement.
	ErrUnsupported = errors.New("unsupported in this version")
	// ErrUnresolvedSourceBinding means the mapping needs verified source matchers
	// for its channel and none were supplied. Per the catalog, it must not run.
	ErrUnresolvedSourceBinding = errors.New("unresolved source binding")
	// ErrDisabled means an override disabled the mapping.
	ErrDisabled = errors.New("mapping disabled by override")
)

var leftover = regexp.MustCompile(`\$\{[A-Za-z]+\}`) //nolint:gochecknoglobals // compiled once

// SourceBinding is the verified set of source-label matchers for one channel
// on one cluster. An empty Matchers map means "verified: no extra matchers
// needed", which renders ${sourceScope} as empty.
type SourceBinding struct {
	Matchers map[string]string
}

// Options controls rendering.
type Options struct {
	// ForwardInterval is the effective ACM forwarding interval. Zero means DefaultForwardInterval.
	ForwardInterval time.Duration
	// SourceBindings maps a catalog sourceChannel to its verified binding.
	SourceBindings map[string]SourceBinding
	// AggregateByIdentity wraps the rendered expression in sum by the
	// mapping's identity labels when its outermost aggregation drops one.
	// Mappings with an explicit SumBy override are left alone.
	AggregateByIdentity bool
}

// Channel names used by the catalog's sourceScopeRequirement.channel.
const (
	// ChannelPlatformAllowlist is ACM's default platform metric allowlist.
	ChannelPlatformAllowlist = pmdictionary.ChannelMetricsList
	// ChannelUserWorkload is the user-workload metric allowlist.
	ChannelUserWorkload = pmdictionary.ChannelUWLMetricsList
)

// LegacyCollectorBindings returns bindings for ACM's legacy metrics-collector,
// which forwards the default allowlist channel without a distinguishing label.
func LegacyCollectorBindings() map[string]SourceBinding {
	return map[string]SourceBinding{ChannelPlatformAllowlist: {}}
}

// Interval returns the effective forwarding interval.
func (o Options) Interval() time.Duration {
	if o.ForwardInterval <= 0 {
		return DefaultForwardInterval
	}
	return o.ForwardInterval
}

// CounterWindow returns 3 forwarding intervals, floored at the catalog minimum.
func (o Options) CounterWindow() time.Duration {
	w := 3 * o.Interval()
	if w < minCounterWindow {
		return minCounterWindow
	}
	return w
}

// Render returns the PromQL for mapping m scoped to the given label matchers.
func Render(m *pmdictionary.Recipe, matchers string, opts Options) (string, error) {
	if m.Disabled != "" {
		return "", fmt.Errorf("%w: %s", ErrDisabled, m.Disabled)
	}
	if len(m.RecordingRuleRequirement) > 0 {
		return "", fmt.Errorf("%w: recording-rule provenance checks", ErrUnsupported)
	}
	if m.QueryScopeRequirement != "" {
		// Physical-server measures are scoped by resolving the server first and
		// matching its verified BareMetalHost identity; the cluster matcher is
		// enough here because validation keeps one series per node_name.
		if m.Class != pmdictionary.ClassResource || !strings.Contains(m.QueryScopeRequirement, "BareMetalHost") {
			return "", fmt.Errorf("%w: BMC/BareMetalHost identity matchers", ErrUnsupported)
		}
	}
	if matchers == "" {
		return "", ErrEmptyScope
	}

	sourceScope := ""
	if req := m.SourceScopeRequirement; req != nil {
		b, ok := opts.SourceBindings[req.Channel]
		if !ok {
			return "", fmt.Errorf("%w: channel %s", ErrUnresolvedSourceBinding, req.Channel)
		}
		sourceScope = b.Selector()
	}

	q := strings.NewReplacer(
		"${scope}", matchers,
		"${sourceScope}", sourceScope,
		"${counterWindow}", Duration(opts.CounterWindow()),
	).Replace(m.PromQL)
	if v := leftover.FindString(q); v != "" {
		return "", fmt.Errorf("%w: template variable %s", ErrUnsupported, v)
	}

	if len(m.SumBy) > 0 {
		q = fmt.Sprintf("sum by (%s) (%s)", strings.Join(m.SumBy, ", "), q)
	} else if opts.AggregateByIdentity {
		q = AggregateByIdentity(q, m.IdentityLabels)
	}
	return q, nil
}

// Selector renders the binding's matchers as a suffix for a label selector:
// ",k1=\"v1\",k2=\"v2\"" in key order, or "" when no matchers are needed.
func (b SourceBinding) Selector() string {
	if len(b.Matchers) == 0 {
		return ""
	}
	var sb strings.Builder
	for _, k := range slices.Sorted(maps.Keys(b.Matchers)) {
		fmt.Fprintf(&sb, ",%s=%s", k, Quote(b.Matchers[k]))
	}
	return sb.String()
}

// Duration formats d as a PromQL duration, using the largest whole unit.
// Non-positive durations have no whole unit, so they render as milliseconds.
func Duration(d time.Duration) string {
	switch {
	case d >= time.Hour && d%time.Hour == 0:
		return fmt.Sprintf("%dh", d/time.Hour)
	case d >= time.Minute && d%time.Minute == 0:
		return fmt.Sprintf("%dm", d/time.Minute)
	case d >= time.Second && d%time.Second == 0:
		return fmt.Sprintf("%ds", d/time.Second)
	default:
		return fmt.Sprintf("%dms", d/time.Millisecond)
	}
}

// aggregationFunctions are the PromQL aggregators whose grouping can drop
// resource identity labels.
var aggregationFunctions = map[string]bool{ //nolint:gochecknoglobals // constant lookup
	"sum": true, "avg": true, "min": true, "max": true, "count": true,
	"group": true, "stddev": true, "stdvar": true, "topk": true,
	"bottomk": true, "quantile": true, "count_values": true,
}

// CheckIdentityAggregation returns the identity labels that the outermost
// aggregation of query drops. An expression whose outermost node is not a
// single aggregation call, including one with a binary operator around it,
// drops nothing measurable and returns nil.
func CheckIdentityAggregation(query string, identityLabels []string) []string {
	mode, grouped, ok := topAggregation(strings.TrimSpace(query))
	if !ok {
		return nil
	}
	switch mode {
	case "by":
		var dropped []string
		for _, label := range identityLabels {
			if !slices.Contains(grouped, label) {
				dropped = append(dropped, label)
			}
		}
		return dropped
	case "without":
		var dropped []string
		for _, label := range identityLabels {
			if slices.Contains(grouped, label) {
				dropped = append(dropped, label)
			}
		}
		return dropped
	default:
		return slices.Clone(identityLabels)
	}
}

// AggregateByIdentity wraps query in sum by (identityLabels) when its
// outermost aggregation drops an identity label. It is a no-op otherwise.
func AggregateByIdentity(query string, identityLabels []string) string {
	if len(identityLabels) == 0 || len(CheckIdentityAggregation(query, identityLabels)) == 0 {
		return query
	}
	labels := slices.Clone(identityLabels)
	slices.Sort(labels)
	return "sum by (" + strings.Join(labels, ",") + ") (" + query + ")"
}

// topAggregation parses an expression that consists of exactly one
// aggregation call, in either grouping form.
func topAggregation(q string) (mode string, labels []string, ok bool) {
	i := 0
	for i < len(q) && isNameChar(q[i]) {
		i++
	}
	if !aggregationFunctions[q[:i]] {
		return "", nil, false
	}
	rest := strings.TrimLeft(q[i:], " \t\n")
	if strings.HasPrefix(rest, "(") {
		end := matchingParen(rest, 0)
		if end < 0 {
			return "", nil, false
		}
		tail := strings.TrimLeft(rest[end+1:], " \t\n")
		if tail == "" {
			return "all", nil, true
		}
		mode, labels, tail, ok = parseGrouping(tail)
		if !ok || tail != "" {
			return "", nil, false
		}
		return mode, labels, true
	}
	mode, labels, rest, ok = parseGrouping(rest)
	if !ok {
		return "", nil, false
	}
	end := matchingParen(rest, 0)
	if end < 0 || strings.TrimSpace(rest[end+1:]) != "" {
		return "", nil, false
	}
	return mode, labels, true
}

// parseGrouping parses "by (labels)" or "without (labels)" and returns what
// follows the closing parenthesis.
func parseGrouping(s string) (mode string, labels []string, rest string, ok bool) {
	switch {
	case hasKeyword(s, "by"):
		mode, s = "by", strings.TrimLeft(s[len("by"):], " \t\n")
	case hasKeyword(s, "without"):
		mode, s = "without", strings.TrimLeft(s[len("without"):], " \t\n")
	default:
		return "", nil, "", false
	}
	end := matchingParen(s, 0)
	if end < 0 {
		return "", nil, "", false
	}
	return mode, splitLabels(s[1:end]), strings.TrimLeft(s[end+1:], " \t\n"), true
}

func isNameChar(b byte) bool {
	return b == '_' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9'
}

func hasKeyword(s, keyword string) bool {
	if !strings.HasPrefix(s, keyword) {
		return false
	}
	return len(s) == len(keyword) || !isNameChar(s[len(keyword)])
}

func matchingParen(s string, open int) int {
	depth := 0
	for i := open; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				return i
			}
		}
	}
	return -1
}

func splitLabels(s string) []string {
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
