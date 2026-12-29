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
	plan, err := newDeletionPlan(ctx, scope, owner, response.LastKnownState, response)
	if err != nil {
		return failed(err)
	}
	machines := scope.client.ComputeV1alpha1().Machines(scope.ns)
	if err := remove(ctx, machines, owner, releaseTarget{
		name: owner.Name, plan: plan, role: deletionMachine, beforeDelete: func() error { return plan.refresh(ctx) },
	}); err != nil {
		return failed(err)
	}

	if err := scope.releaseDisks(ctx, owner, store, creds.Repository, plan); err != nil {
		return failed(err)
	}
	return response, nil
}

func (s *scope) releaseDisks(ctx context.Context, owner provider.Identity, store Bootstrap, repo string, plan *deletionPlan) error {
	volumes := s.client.StorageV1alpha1().Volumes(s.ns)
	// Keep the disks discoverable in ListMachines until the registry has
	// accepted cleanup, even when MCM is collecting an orphan. Revalidate all
	// three persisted identities immediately before every destructive write.
	if err := plan.refresh(ctx); err != nil {
		return err
	}
	source, err := bootstrapReference(plan.bootstrap, owner, repo)
	if err != nil {
		return err
	}
	if err := store.Delete(ctx, owner, source); err != nil {
		return status.Error(codes.Unavailable, "removing bootstrap manifest")
	}
	releaseDisk := func(name string, role deletionRole) error {
		if plan.identity(role).Absent {
			return nil
		}
		return remove(ctx, volumes, owner, releaseTarget{
			name: owner.VolumeName(name), plan: plan, role: role, beforeDelete: func() error { return plan.refresh(ctx) },
		})
	}
	if err := releaseDisk("bootstrap", deletionBootstrap); err != nil {
		return err
	}
	if err := releaseDisk("root", deletionRoot); err != nil {
		return err
	}
	return plan.refresh(ctx)
}

type resources[T metav1.Object] interface {
	Get(context.Context, string, metav1.GetOptions) (T, error)
	Delete(context.Context, string, metav1.DeleteOptions) error
}

type releaseTarget struct {
	name         string
	plan         *deletionPlan
	role         deletionRole
	beforeDelete func() error
}

func (t releaseTarget) current(obj metav1.Object, owner provider.Identity) (bool, error) {
	want := t.plan.identity(t.role)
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

// A successful DELETE can leave finalizers running. Only a fresh read
// can confirm release. Never issue a second DELETE after acceptance.
func remove[T metav1.Object](ctx context.Context, c resources[T], owner provider.Identity, target releaseTarget) error {
	name := target.name
	var conflictedVersion string
	accepted := false
	for ctx.Err() == nil {
		obj, err := c.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return target.plan.markAbsent(target.role)
		}
		if err != nil {
			return centralError(err, "reading "+name+" before deletion")
		}
		done, err := target.current(obj, owner)
		if err != nil {
			return err
		}
		if done {
			return nil
		}
		disk, isVolume := any(obj).(*storage.Volume)
		held := isVolume && disk.Status.Holder != nil
		if !accepted && !held && obj.GetDeletionTimestamp() == nil {
			uid, rv := obj.GetUID(), obj.GetResourceVersion()
			if conflictedVersion != "" && conflictedVersion == rv {
				return status.Error(codes.Aborted, "conflict deleting "+name)
			}
			if target.beforeDelete != nil {
				if err := target.beforeDelete(); err != nil {
					return err
				}
			}
			if target.plan.identity(target.role).Absent {
				continue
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
