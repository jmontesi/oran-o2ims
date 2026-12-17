/*
SPDX-FileCopyrightText: Red Hat

SPDX-License-Identifier: Apache-2.0
*/

package pmdictionary

import (
	"context"
	"errors"

	"github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const defaultMetricsList = `
names:
  - node_memory_MemTotal_bytes
  - kube_node_info
matches:
  - __name__="workqueue_depth",job="apiserver"
  - job="no-name"
  - __name__=~"regex_.*"
renames:
  mixin_pod_workload: namespace_workload_pod:kube_pod_owner:relabel
recording_rules:
  - record: cluster:capacity_cpu_cores:sum
    expr: sum(x)
collect_rules:
  - group: SNOResourceUsage
    rules:
      - collect: SNOHighCPUUsage
        names:
          - container_cpu_cfs_periods_total
        matches:
          - __name__="container_memory_cache"
`

func allowlistConfigMap(name string, data map[string]string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: AllowlistNamespace},
		Data:       data,
	}
}

var _ = ginkgo.Describe("ParseAllowlist", func() {
	ginkgo.It("collects every forwarded name per channel", func() {
		a, err := ParseAllowlist(map[string]string{ChannelMetricsList: defaultMetricsList}, nil)
		Expect(err).ToNot(HaveOccurred())
		for _, name := range []string{
			"node_memory_MemTotal_bytes", "kube_node_info", "workqueue_depth",
			"namespace_workload_pod:kube_pod_owner:relabel", "cluster:capacity_cpu_cores:sum",
			"container_cpu_cfs_periods_total", "container_memory_cache",
		} {
			Expect(a.Allows(ChannelMetricsList, name)).To(BeTrue(), name)
		}
		Expect(a.Allows(ChannelMetricsList, "mixin_pod_workload")).To(BeFalse(), "a rename forwards only its target")
		Expect(a.Allows(ChannelMetricsList, "regex_.*")).To(BeFalse(), "a regex match names no exact metric")
		Expect(a.Allows(ChannelUWLMetricsList, "kube_node_info")).To(BeFalse(), "channels are separate")
	})

	ginkgo.It("adds custom names and removes names with a leading dash", func() {
		a, err := ParseAllowlist(
			map[string]string{ChannelMetricsList: defaultMetricsList},
			map[string]string{
				ChannelMetricsList:    "names:\n  - baremetal_fan_status\n  - -kube_node_info\n",
				ChannelUWLMetricsList: "names:\n  - my_app_requests\n",
			})
		Expect(err).ToNot(HaveOccurred())
		Expect(a.Allows(ChannelMetricsList, "baremetal_fan_status")).To(BeTrue())
		Expect(a.Allows(ChannelMetricsList, "kube_node_info")).To(BeFalse())
		Expect(a.Allows(ChannelUWLMetricsList, "my_app_requests")).To(BeTrue())
	})

	ginkgo.It("fails on malformed YAML and names the ConfigMap", func() {
		_, err := ParseAllowlist(nil, map[string]string{ChannelMetricsList: "names: [unterminated"})
		Expect(err).To(MatchError(ContainSubstring(CustomAllowlistName)))
	})
})

var _ = ginkgo.DescribeTable("matchName",
	func(match, want string) {
		Expect(matchName(match)).To(Equal(want))
	},
	ginkgo.Entry("name only", `__name__="up"`, "up"),
	ginkgo.Entry("name after another label", `job="x", __name__="up"`, "up"),
	ginkgo.Entry("regex", `__name__=~"up.*"`, ""),
	ginkgo.Entry("no name", `job="x"`, ""),
)

var _ = ginkgo.Describe("ConfigMapAllowlist", func() {
	ctx := context.Background()

	ginkgo.It("merges the default and custom ConfigMaps", func() {
		client := k8sfake.NewSimpleClientset(
			allowlistConfigMap(DefaultAllowlistName, map[string]string{ChannelMetricsList: "names:\n  - up\n"}),
			allowlistConfigMap(CustomAllowlistName, map[string]string{ChannelMetricsList: "names:\n  - baremetal_fan_status\n"}),
		)
		a, err := ConfigMapAllowlist{Client: client.CoreV1()}.Allowlist(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(a.Allows(ChannelMetricsList, "up")).To(BeTrue())
		Expect(a.Allows(ChannelMetricsList, "baremetal_fan_status")).To(BeTrue())
	})

	ginkgo.It("treats a missing custom ConfigMap as empty", func() {
		client := k8sfake.NewSimpleClientset(
			allowlistConfigMap(DefaultAllowlistName, map[string]string{ChannelMetricsList: "names:\n  - up\n"}))
		a, err := ConfigMapAllowlist{Client: client.CoreV1()}.Allowlist(ctx)
		Expect(err).ToNot(HaveOccurred())
		Expect(a.Allows(ChannelMetricsList, "up")).To(BeTrue())
	})

	ginkgo.It("fails without the default ConfigMap", func() {
		_, err := ConfigMapAllowlist{Client: k8sfake.NewSimpleClientset().CoreV1()}.Allowlist(ctx)
		Expect(err).To(MatchError(ContainSubstring(DefaultAllowlistName)))
	})

	ginkgo.It("fails when the custom ConfigMap cannot be read", func() {
		client := k8sfake.NewSimpleClientset(
			allowlistConfigMap(DefaultAllowlistName, map[string]string{ChannelMetricsList: "names:\n  - up\n"}))
		boom := errors.New("forbidden")
		client.PrependReactor("get", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
			if a.(k8stesting.GetAction).GetName() == CustomAllowlistName {
				return true, nil, boom
			}
			return false, nil, nil
		})
		_, err := ConfigMapAllowlist{Client: client.CoreV1(), Namespace: AllowlistNamespace}.Allowlist(ctx)
		Expect(err).To(MatchError(boom))
	})
})
