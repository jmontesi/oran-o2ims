/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

// Package serviceconfig configures the ACM read path independently of the
// presence of MultiClusterObservability CRDs on the hub.
package serviceconfig

import (
	"errors"
	"net/url"
	"time"
)

const (
	DefaultQuerierURL    = "http://observability-thanos-query.open-cluster-management-observability.svc:9090"
	DefaultIntervalFloor = 5 * time.Minute
)

type Config struct {
	ThanosQuerierURL        string
	CollectionIntervalFloor time.Duration
}

func (c Config) Validate() error {
	u, err := url.Parse(c.ThanosQuerierURL)
	if err != nil || u.Hostname() == "" || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return errors.New("Thanos querier URL must be an absolute HTTP(S) endpoint without credentials, query or fragment")
	}
	if c.CollectionIntervalFloor <= 0 {
		return errors.New("ACM collection interval floor must be positive")
	}
	return nil
}
