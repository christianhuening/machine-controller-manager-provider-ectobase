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

	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

func (d *Driver) DeleteMachine(ctx context.Context, r *mcm.DeleteMachineRequest) (*mcm.DeleteMachineResponse, error) {
	if r == nil {
		return nil, status.Error(codes.InvalidArgument, "missing delete request")
	}
	response := &mcm.DeleteMachineResponse{}
	if r.Machine != nil {
		response.LastKnownState = r.Machine.Status.LastKnownState
	}
	failed := func(err error) (*mcm.DeleteMachineResponse, error) {
		if response.LastKnownState == "" {
			return nil, err
		}
		return response, err
	}
	scope, err := d.scope(r.MachineClass, r.Secret)
	if err != nil {
		return failed(err)
	}
	owner, err := scope.identity(r.Machine)
	if err != nil {
		return failed(err)
	}
	creds, err := provider.Bootstrap(r.Secret)
	if err != nil {
		return failed(status.Error(codes.InvalidArgument, err.Error()))
	}
	store, err := d.repository(creds)
	if err != nil {
		return failed(err)
	}
	// MCM treats even retryable errors as a failed operation. Give Central
	// time to finalize all three objects before asking MCM for another try.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	plan, err := newDeletionPlan(ctx, scope, owner, response)
	if err != nil {
		return failed(err)
	}
	// The bootstrap Volume can disappear while Central finalizes the Machine.
	// Keep its validated digest for this call without persisting it in status.
	source, err := bootstrapReference(plan.bootstrap.latest, owner, creds.Repository)
	if err != nil {
		return failed(err)
	}
	machines := scope.client.ComputeV1alpha1().Machines(scope.ns)
	if err := remove(ctx, machines, plan, &plan.machine); err != nil {
		return failed(err)
	}

	if err := plan.releaseDisks(ctx, store, creds.Repository, source); err != nil {
		return failed(err)
	}
	return response, nil
}

func (plan *deletionPlan) releaseDisks(ctx context.Context, store Bootstrap, repo, source string) error {
	volumes := plan.scope.client.StorageV1alpha1().Volumes(plan.scope.ns)
	// Keep the disks discoverable in ListMachines until the registry has
	// accepted cleanup, even when MCM is collecting an orphan. Revalidate all
	// three identities before registry cleanup and each Central DELETE.
	if err := plan.refresh(ctx); err != nil {
		return err
	}
	currentSource, err := bootstrapReference(plan.bootstrap.latest, plan.owner, repo)
	if err != nil {
		return err
	}
	if currentSource != "" && currentSource != source {
		return status.Error(codes.Aborted, "bootstrap source changed during release")
	}
	if err := store.Delete(ctx, plan.owner, source); err != nil {
		return status.Error(codes.Unavailable, "removing bootstrap manifest")
	}
	for _, disk := range []*releaseTarget[*storage.Volume]{&plan.bootstrap, &plan.root} {
		if disk.saved.Absent {
			continue
		}
		if err := remove(ctx, volumes, plan, disk); err != nil {
			return err
		}
	}
	return plan.refresh(ctx)
}

type resources[T metav1.Object] interface {
	Get(context.Context, string, metav1.GetOptions) (T, error)
	Delete(context.Context, string, metav1.DeleteOptions) error
}

// Only saved belongs to the serialized deletion state. The latest object
// supplies the holder, finalizer status and version for this call.
type releaseTarget[T metav1.Object] struct {
	name   string
	saved  *deletionResource
	latest T
}

func (t *releaseTarget[T]) current(obj metav1.Object, owner provider.Identity) (bool, error) {
	want := t.saved
	owned := owner.Owns(obj.GetLabels())
	if want.Absent {
		if vm, ok := obj.(*compute.Machine); ok && !owned {
			return true, checkReplacement(vm, owner, t.name)
		}
		return false, status.Error(codes.Aborted, "resource reappeared during release of "+t.name)
	}
	if !owned || want.UID != obj.GetUID() {
		return false, status.Error(codes.Aborted, "identity changed during release of "+t.name)
	}
	return false, nil
}

func readyForDelete(obj metav1.Object) bool {
	disk, isVolume := obj.(*storage.Volume)
	return obj.GetDeletionTimestamp() == nil && (!isVolume || disk.Status.Holder == nil)
}

// A successful DELETE can leave finalizers running. Only a fresh read
// can confirm release. Never issue a second DELETE after acceptance.
func remove[T metav1.Object](ctx context.Context, c resources[T], plan *deletionPlan, target *releaseTarget[T]) error {
	name := target.name
	var conflictedVersion string
	accepted := false
	for ctx.Err() == nil {
		obj, err := c.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			*target.saved = absentResource()
			return plan.sync()
		}
		if err != nil {
			return centralError(err, "reading "+name+" before deletion")
		}
		done, err := target.current(obj, plan.owner)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		ready := !accepted && readyForDelete(obj)
		if ready {
			if err := plan.refresh(ctx); err != nil {
				return err
			}
			if target.saved.Absent {
				return nil
			}
			ready = readyForDelete(target.latest)
		}
		if ready {
			uid, rv := target.latest.GetUID(), target.latest.GetResourceVersion()
			if conflictedVersion != "" && conflictedVersion == rv {
				return status.Error(codes.Aborted, "conflict deleting "+name)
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
