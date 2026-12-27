// SPDX-License-Identifier: Apache-2.0

// Package driver manages Ectobase tenant resources for one Gardener machine.
package driver

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strings"

	central "github.com/ectobase/ectobase/client-go/clientset/versioned"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/json"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Bootstrap interface {
	Publish(context.Context, string, string, []byte) (string, error)
	Delete(context.Context, string, string) error
}

// New resolves credentials on every operation so secret rotation takes effect immediately.
func New() mcm.Driver { return &Driver{} }

type Driver struct {
	client central.Interface
	store  Bootstrap
}

// WithClients binds the driver to a preconfigured central API and bootstrap repository.
func WithClients(client central.Interface, store Bootstrap) *Driver {
	return &Driver{client: client, store: store}
}

func (d *Driver) GetMachineStatus(ctx context.Context, r *mcm.GetMachineStatusRequest) (*mcm.GetMachineStatusResponse, error) {
	if r == nil {
		return nil, status.Error(codes.InvalidArgument, "missing status request")
	}
	scope, err := d.scope(r.MachineClass, r.Secret)
	if err != nil {
		return nil, err
	}
	owner, err := scope.identity(r.Machine)
	if err != nil {
		return nil, err
	}
	vm, err := scope.client.ComputeV1alpha1().Machines(scope.ns).Get(ctx, owner.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, status.Error(codes.NotFound, "central Machine not found")
	}
	if err != nil {
		return nil, centralError(err, "reading central Machine")
	}
	if !owner.owns(vm.Labels) {
		if r.Machine.DeletionTimestamp != nil {
			return nil, status.Error(codes.NotFound, "no matching central Machine")
		}
		return nil, status.Error(codes.AlreadyExists, "central Machine belongs to another owner")
	}
	if vm.DeletionTimestamp != nil {
		return nil, status.Error(codes.Unavailable, "central Machine is terminating")
	}
	return &mcm.GetMachineStatusResponse{NodeName: vm.Name, ProviderID: provider.ID(vm.Namespace, vm.Name, vm.Labels[provider.UIDLabel])}, nil
}

type scope struct {
	client central.Interface
	spec   provider.Spec
	ns     string
}

func (d *Driver) scope(class *machine.MachineClass, secret *v1.Secret) (*scope, error) {
	if class == nil || class.Provider != provider.Type {
		return nil, status.Error(codes.InvalidArgument, "require an ectobase MachineClass")
	}
	var spec provider.Spec
	if strict, err := json.UnmarshalStrict(class.ProviderSpec.Raw, &spec); err != nil || len(strict) > 0 {
		return nil, status.Error(codes.InvalidArgument, "invalid MachineClass providerSpec")
	}
	if err := spec.Validate(); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	config, ns, err := provider.Central(secret)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	client := d.client
	if client == nil {
		client, err = central.NewForConfig(config)
		if err != nil {
			return nil, status.Error(codes.InvalidArgument, "invalid central client settings")
		}
	}
	return &scope{client: client, spec: spec, ns: ns}, nil
}

type identity struct{ name, uid, cluster string }

// MCM's orphan collector supplies only the provider ID. A restored seed
// Machine also has a different UID, but retains its original provider ID.
func (s *scope) identity(vm *machine.Machine) (identity, error) {
	if vm == nil || len(validation.IsDNS1123Label(vm.Name)) > 0 {
		return identity{}, status.Error(codes.InvalidArgument, "invalid Machine name")
	}
	uid := string(vm.UID)
	if id := vm.Spec.ProviderID; id != "" {
		var ok bool
		if uid, ok = strings.CutPrefix(id, provider.ID(s.ns, vm.Name, "")); !ok {
			return identity{}, status.Error(codes.InvalidArgument, "provider ID does not match tenant or Machine")
		}
	}
	if len(validation.IsDNS1123Label(uid)) > 0 {
		return identity{}, status.Error(codes.InvalidArgument, "invalid Machine UID")
	}
	return identity{name: vm.Name, uid: uid, cluster: s.spec.ClusterID}, nil
}

func (i identity) owns(labels map[string]string) bool {
	return labels[provider.MachineLabel] == i.name && labels[provider.ClusterLabel] == i.cluster && labels[provider.UIDLabel] == i.uid
}

// ListMachines also reports interrupted creations and deletions. MCM may
// need another orphan sweep after the central Machine has disappeared.
func (d *Driver) ListMachines(ctx context.Context, r *mcm.ListMachinesRequest) (*mcm.ListMachinesResponse, error) {
	if r == nil {
		return nil, status.Error(codes.InvalidArgument, "missing list request")
	}
	scope, err := d.scope(r.MachineClass, r.Secret)
	if err != nil {
		return nil, err
	}
	opts := metav1.ListOptions{LabelSelector: provider.ClusterLabel + "=" + scope.spec.ClusterID}
	machines, err := scope.client.ComputeV1alpha1().Machines(scope.ns).List(ctx, opts)
	if err != nil {
		return nil, centralError(err, "listing central Machines")
	}
	disks, err := scope.client.StorageV1alpha1().Volumes(scope.ns).List(ctx, opts)
	if err != nil {
		return nil, centralError(err, "listing central Volumes")
	}
	result := &mcm.ListMachinesResponse{MachineList: map[string]string{}}
	add := func(labels map[string]string) {
		name, uid := labels[provider.MachineLabel], labels[provider.UIDLabel]
		if len(validation.IsDNS1123Label(name)) == 0 && len(validation.IsDNS1123Label(uid)) == 0 {
			result.MachineList[provider.ID(scope.ns, name, uid)] = name
		}
	}
	for _, vm := range machines.Items {
		if vm.Labels[provider.MachineLabel] == vm.Name {
			add(vm.Labels)
		}
	}
	for _, disk := range disks.Items {
		add(disk.Labels)
	}
	return result, nil
}

// A Machine name may already fill all 63 bytes of a Volume name. Include
// the incarnation to avoid reattaching a previous worker's disks.
func (i identity) disk(role string) string {
	key := sha256.Sum256([]byte(i.cluster + "/" + i.name + "/" + i.uid))
	return fmt.Sprintf("%.32s-%x-%s", i.name, key[:10], role)
}

// All attachments are part of the central Machine spec at creation.
func (*Driver) InitializeMachine(context.Context, *mcm.InitializeMachineRequest) (*mcm.InitializeMachineResponse, error) {
	return nil, status.Error(codes.Unimplemented, "no post-create initialization")
}

// Root and config drives are not Shoot persistent volumes. MCM calls this
// during drain, including for PVs belonging to other CSI drivers.
func (*Driver) GetVolumeIDs(context.Context, *mcm.GetVolumeIDsRequest) (*mcm.GetVolumeIDsResponse, error) {
	return &mcm.GetVolumeIDsResponse{}, nil
}

// Do not copy upstream response bodies or authentication details into MCM status.
func centralError(err error, operation string) error {
	code := codes.Unavailable
	switch {
	case apierrors.IsForbidden(err):
		code = codes.PermissionDenied
	case apierrors.IsUnauthorized(err):
		code = codes.Unauthenticated
	case apierrors.IsInvalid(err) || apierrors.IsBadRequest(err):
		code = codes.InvalidArgument
	case apierrors.IsConflict(err):
		code = codes.Aborted
	case apierrors.IsTooManyRequests(err):
		code = codes.ResourceExhausted
	}
	return status.Error(code, operation)
}
