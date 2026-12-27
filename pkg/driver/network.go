// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"context"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

// NetworkLookup reads the current EVPN Network by tenant and name.
type NetworkLookup func(context.Context, string, string) (*evpn.Network, error)

func networkReader(cfg *rest.Config) (NetworkLookup, error) {
	c, err := dynamic.NewForConfig(cfg)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid network client settings")
	}
	networks := c.Resource(evpn.GroupVersion.WithResource("networks"))
	return func(ctx context.Context, tenant, name string) (*evpn.Network, error) {
		obj, err := networks.Namespace(tenant).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, err
		}
		network := &evpn.Network{}
		return network, runtime.DefaultUnstructuredConverter.FromUnstructured(obj.Object, network)
	}, nil
}

func (s *scope) checkNetwork(ctx context.Context) error {
	n, err := s.networks(ctx, s.ns, s.spec.Network)
	if err != nil {
		return centralError(err, "checking EVPN Network")
	}
	if n == nil || string(n.UID) != s.spec.NetworkUID || n.Namespace != s.ns || n.Name != s.spec.Network {
		return status.Error(codes.FailedPrecondition, "EVPN Network identity changed")
	}
	if !provider.NetworkReady(n) {
		return status.Error(codes.Unavailable, "waiting for EVPN Network readiness")
	}
	return nil
}
