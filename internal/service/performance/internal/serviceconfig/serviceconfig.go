/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package serviceconfig configures the ACM read path independently of the
// presence of MultiClusterObservability CRDs on the hub.
package serviceconfig

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/url"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/dynamic"
)

const (
	DefaultQuerierURL    = "http://observability-thanos-query.open-cluster-management-observability.svc:9090"
	DefaultIntervalFloor = 5 * time.Minute
)

type Config struct {
	ThanosQuerierURL string
	MCOName          string
}

func (c Config) Validate() error {
	u, err := url.Parse(c.ThanosQuerierURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("Thanos querier URL must be an absolute HTTP(S) endpoint without credentials, query or fragment")
	}
	return nil
}

// CollectionInterval performs an uncached GET on each call. It never starts a CRD informer.
func CollectionInterval(ctx context.Context, hub dynamic.Interface, name string) (time.Duration, error) {
	resource := schema.GroupVersionResource{Group: "observability.open-cluster-management.io", Version: "v1beta2", Resource: "multiclusterobservabilities"}
	mco, err := hub.Resource(resource).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return 0, fmt.Errorf("read MultiClusterObservability %s: %w", name, err)
	}
	seconds, found, err := unstructured.NestedInt64(mco.Object, "spec", "observabilityAddonSpec", "interval")
	if err != nil {
		return 0, fmt.Errorf("decode ACM collection interval: %w", err)
	}
	if !found {
		return DefaultIntervalFloor, nil
	}
	if seconds <= 0 || seconds > math.MaxInt64/int64(time.Second) {
		return 0, fmt.Errorf("invalid ACM collection interval %d", seconds)
	}
	return time.Duration(seconds) * time.Second, nil
}
