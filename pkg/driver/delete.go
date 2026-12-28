// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"context"
	"time"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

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
	// MCM treats even retryable errors as a failed operation. Give Central
	// time to finalize all three objects before asking MCM for another try.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	machines := scope.client.ComputeV1alpha1().Machines(scope.ns)
	volumes := scope.client.StorageV1alpha1().Volumes(scope.ns)
	if err := remove(ctx, machines, owner, owner.Name, nil); err != nil {
		return nil, err
	}

	// Keep the disks discoverable in ListMachines until the registry has
	// accepted cleanup, even when MCM is collecting an orphan.
	source, err := scope.bootstrapSource(ctx, owner, creds.Repository)
	if err != nil {
		return nil, err
	}
	// Central assigns disk holders separately. A same-name replacement
	// may already reference our disks before it appears as their holder.
	// Recheck the Machine last, immediately before each destructive write.
	var released []string
	checkReleased := func() error {
		for _, name := range released {
			if err := confirmRelease(ctx, volumes, owner, name); err != nil {
				return err
			}
		}
		return confirmRelease(ctx, machines, owner, owner.Name)
	}
	if err := checkReleased(); err != nil {
		return nil, err
	}
	if err := store.Delete(ctx, owner, source); err != nil {
		return nil, status.Error(codes.Unavailable, "removing bootstrap manifest")
	}
	for _, role := range []string{"bootstrap", "root"} {
		name := owner.VolumeName(role)
		if err := remove(ctx, volumes, owner, name, checkReleased); err != nil {
			return nil, err
		}
		released = append(released, name)
	}
	if err := checkReleased(); err != nil {
		return nil, err
	}
	return &mcm.DeleteMachineResponse{}, nil
}

type resources[T metav1.Object] interface {
	Get(context.Context, string, metav1.GetOptions) (T, error)
	Delete(context.Context, string, metav1.DeleteOptions) error
}

func confirmRelease[T metav1.Object](ctx context.Context, c resources[T], owner provider.Identity, name string) error {
	obj, err := c.Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return centralError(err, "confirming release of "+name)
	}
	if owner.Owns(obj.GetLabels()) {
		return status.Error(codes.Aborted, "resource reappeared during release of "+name)
	}
	return checkReplacement(obj, owner, name)
}

// A successful DELETE can leave finalizers running. Only a fresh read
// can confirm release. Never issue a second DELETE after acceptance.
func remove[T metav1.Object](ctx context.Context, c resources[T], owner provider.Identity, name string, beforeDelete func() error) error {
	var observed types.UID
	var conflictedVersion string
	accepted := false
	for ctx.Err() == nil {
		obj, err := c.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return centralError(err, "reading "+name+" before deletion")
		}
		owned := owner.Owns(obj.GetLabels())
		if observed != "" && (observed != obj.GetUID() || !owned) {
			return status.Error(codes.Aborted, "identity changed during release of "+name)
		}
		if !owned {
			return checkReplacement(obj, owner, name)
		}
		observed = obj.GetUID()
		disk, isVolume := any(obj).(*storage.Volume)
		held := isVolume && disk.Status.Holder != nil
		if !accepted && !held && obj.GetDeletionTimestamp() == nil {
			uid, rv := obj.GetUID(), obj.GetResourceVersion()
			if conflictedVersion != "" && conflictedVersion == rv {
				return status.Error(codes.Aborted, "conflict deleting "+name)
			}
			if beforeDelete != nil {
				if err := beforeDelete(); err != nil {
					return err
				}
			}
			err := c.Delete(ctx, name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &uid, ResourceVersion: &rv}})
			if err == nil || apierrors.IsNotFound(err) {
				accepted = true
				continue
			}
			if !apierrors.IsConflict(err) || rv == "" {
				return centralError(err, "deleting "+name)
			}
			// A concurrent status update can make the version stale. Retry only
			// after a fresh read of the same owned object at a different version.
			conflictedVersion = rv
		}
		select {
		case <-ctx.Done():
		case <-time.After(time.Second):
		}
	}
	return status.Error(codes.Unavailable, "waiting for release of "+name)
}

func checkReplacement(obj metav1.Object, owner provider.Identity, name string) error {
	// A new incarnation can take the name while old disks are being
	// released. Never touch the replacement or a disk it still names.
	if vm, ok := obj.(*compute.Machine); ok {
		for _, disk := range vm.Spec.Volumes {
			if disk.VolumeRef.Name == owner.VolumeName("root") || disk.VolumeRef.Name == owner.VolumeName("bootstrap") {
				return status.Error(codes.FailedPrecondition, "replacement references old disks")
			}
		}
		return nil
	}
	return status.Error(codes.FailedPrecondition, "ownership mismatch for "+name)
}
