// SPDX-License-Identifier: Apache-2.0

package provider

import (
	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"k8s.io/apimachinery/pkg/api/meta"
)

// NetworkReady matches the requirements for an EVPN attachment.
func NetworkReady(n *evpn.Network) bool {
	return n.DeletionTimestamp == nil && n.Status.VNI != 0 && n.Status.MTU >= 576 && meta.IsStatusConditionTrue(n.Status.Conditions, evpn.ConditionReady)
}
