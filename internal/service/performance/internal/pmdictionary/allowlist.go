/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"context"
	"fmt"
	"regexp"
	"strings"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	corev1client "k8s.io/client-go/kubernetes/typed/core/v1"
	"sigs.k8s.io/yaml"
)

// Allowlist channels: the ConfigMap data keys, and the catalog's sourceChannel values.
const (
	// ChannelMetricsList is ACM's platform metric allowlist.
	ChannelMetricsList = "metrics_list.yaml"
	// ChannelUWLMetricsList is ACM's user-workload metric allowlist.
	ChannelUWLMetricsList = "uwl_metrics_list.yaml"
)

// ACM Observability allowlist ConfigMaps.
const (
	AllowlistNamespace       = "open-cluster-management-observability"
	DefaultAllowlistName     = "observability-metrics-allowlist"
	CustomAllowlistName      = "observability-metrics-custom-allowlist"
	allowlistRemovalPrefix   = "-"
	metricNameLabel          = "__name__"
	allowlistMatcherSplitter = ","
)

// allowlistDoc is one channel document of an allowlist ConfigMap. Only the
// fields that name forwarded metrics are read.
type allowlistDoc struct {
	Names          []string          `json:"names"`
	Matches        []string          `json:"matches"`
	Renames        map[string]string `json:"renames"`
	RecordingRules []struct {
		Record string `json:"record"`
	} `json:"recording_rules"`
	CollectRules []struct {
		Rules []struct {
			Names   []string `json:"names"`
			Matches []string `json:"matches"`
		} `json:"rules"`
	} `json:"collect_rules"`
}

// Allowlist is the set of metric names ACM forwards, per channel.
type Allowlist map[string]map[string]struct{}

// Allows reports whether channel forwards metric.
func (a Allowlist) Allows(channel, metric string) bool {
	_, ok := a[channel][metric]
	return ok
}

// ParseAllowlist merges the default and custom allowlist ConfigMap data. A
// custom name with a leading "-" removes that name from the default list.
// Conditionally collected names (collect_rules) count as forwarded: advertised
// does not guarantee data.
func ParseAllowlist(defaults, custom map[string]string) (Allowlist, error) {
	out := Allowlist{}
	for _, src := range []struct {
		name string
		data map[string]string
	}{{DefaultAllowlistName, defaults}, {CustomAllowlistName, custom}} {
		for channel, body := range src.data {
			var doc allowlistDoc
			if err := yaml.Unmarshal([]byte(body), &doc); err != nil {
				return nil, fmt.Errorf("parse %s %s: %w", src.name, channel, err)
			}
			names := out[channel]
			if names == nil {
				names = map[string]struct{}{}
				out[channel] = names
			}
			doc.addTo(names)
		}
	}
	return out, nil
}

func (d allowlistDoc) addTo(names map[string]struct{}) {
	add := func(n string) {
		if removed, ok := strings.CutPrefix(n, allowlistRemovalPrefix); ok {
			delete(names, removed)
			return
		}
		if n != "" {
			names[n] = struct{}{}
		}
	}
	for _, n := range d.Names {
		add(n)
	}
	for _, m := range d.Matches {
		add(matchName(m))
	}
	for _, to := range d.Renames {
		add(to)
	}
	for _, r := range d.RecordingRules {
		add(r.Record)
	}
	for _, g := range d.CollectRules {
		for _, r := range g.Rules {
			for _, n := range r.Names {
				add(n)
			}
			for _, m := range r.Matches {
				add(matchName(m))
			}
		}
	}
}

var matchNamePattern = regexp.MustCompile(`^\s*` + metricNameLabel + `\s*=\s*"([^"]+)"\s*$`) //nolint:gochecknoglobals // compiled once

// matchName returns the exact metric name a matches entry such as
// `__name__="foo",job="bar"` selects, or "" when it selects none exactly.
func matchName(match string) string {
	for _, part := range strings.Split(match, allowlistMatcherSplitter) {
		if sub := matchNamePattern.FindStringSubmatch(part); sub != nil {
			return sub[1]
		}
	}
	return ""
}

// AllowlistSource reads ACM's current allowlist.
type AllowlistSource interface {
	Allowlist(ctx context.Context) (Allowlist, error)
}

// ConfigMapAllowlist reads the allowlist ConfigMaps from the hub. The default
// ConfigMap is required; the custom one is optional.
type ConfigMapAllowlist struct {
	Client corev1client.ConfigMapsGetter
	// Namespace defaults to AllowlistNamespace.
	Namespace string
}

// Allowlist implements AllowlistSource.
func (c ConfigMapAllowlist) Allowlist(ctx context.Context) (Allowlist, error) {
	ns := c.Namespace
	if ns == "" {
		ns = AllowlistNamespace
	}
	cms := c.Client.ConfigMaps(ns)
	defaults, err := cms.Get(ctx, DefaultAllowlistName, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("get %s/%s: %w", ns, DefaultAllowlistName, err)
	}
	var custom map[string]string
	switch cm, err := cms.Get(ctx, CustomAllowlistName, metav1.GetOptions{}); {
	case err == nil:
		custom = cm.Data
	case !apierrors.IsNotFound(err):
		return nil, fmt.Errorf("get %s/%s: %w", ns, CustomAllowlistName, err)
	}
	return ParseAllowlist(defaults.Data, custom)
}
