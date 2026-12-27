// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"context"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

func (d *Driver) DeleteMachine(ctx context.Context, r *mcm.DeleteMachineRequest) (*mcm.DeleteMachineResponse, error) {
	if r == nil {
		return nil, status.Error(codes.InvalidArgument, "missing delete request")
	}
	scope, err := d.scope(r.MachineClass, r.Secret)
	if err != nil {
		return nil, err
	}
	owner, err := scope.identity(r.Machine)
	if err != nil {
		return nil, err
	}
	creds, err := provider.Bootstrap(r.Secret)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	store, err := d.repository(creds)
	if err != nil {
		return nil, err
	}
	if err := remove(ctx, scope.client.ComputeV1alpha1().Machines(scope.ns), owner, owner.Name); err != nil {
		return nil, err
	}

	// Keep the disks discoverable in ListMachines until the registry has
	// accepted cleanup, even when MCM is collecting an orphan.
	source, err := scope.bootstrapSource(ctx, owner, creds.Repository)
	if err != nil {
		return nil, err
	}
	if err := store.Delete(ctx, owner, source); err != nil {
		return nil, status.Error(codes.Unavailable, "removing bootstrap manifest")
	}
	for _, role := range []string{"bootstrap", "root"} {
		if err := remove(ctx, scope.client.StorageV1alpha1().Volumes(scope.ns), owner, owner.VolumeName(role)); err != nil {
			return nil, err
		}
	}
	return &mcm.DeleteMachineResponse{}, nil
}

type resources[T metav1.Object] interface {
	Get(context.Context, string, metav1.GetOptions) (T, error)
	Delete(context.Context, string, metav1.DeleteOptions) error
}

// A successful DELETE can leave finalizers running. Only a fresh NotFound
// permits the next stage. Central handles release and fencing.
func remove[T metav1.Object](ctx context.Context, c resources[T], owner provider.Identity, name string) error {
	obj, err := c.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return centralError(err, "reading "+name+" before deletion")
	}
	if !owner.Owns(obj.GetLabels()) {
		// A new incarnation can take the name while old disks are being
		// released. Never touch the replacement or a disk it still names.
		if vm, ok := any(obj).(*compute.Machine); ok {
			for _, disk := range vm.Spec.Volumes {
				if disk.VolumeRef.Name == owner.VolumeName("root") || disk.VolumeRef.Name == owner.VolumeName("bootstrap") {
					return status.Error(codes.FailedPrecondition, "replacement references old disks")
				}
			}
			return nil
		}
		return status.Error(codes.FailedPrecondition, "ownership mismatch for "+name)
	}
	if disk, ok := any(obj).(*storage.Volume); ok && disk.Status.Holder != nil {
		return status.Error(codes.Unavailable, "waiting for release of "+name)
	}
	if obj.GetDeletionTimestamp() == nil {
		uid, rv := obj.GetUID(), obj.GetResourceVersion()
		err = c.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
		if err != nil && !apierrors.IsNotFound(err) {
			return centralError(err, "deleting "+name)
		}
		_, err = c.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
	}
	return status.Error(codes.Unavailable, "waiting for release of "+name)
}
