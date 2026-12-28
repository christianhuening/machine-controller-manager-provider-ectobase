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
	if r.Machine == nil {
		return nil, status.Error(codes.InvalidArgument, "missing Machine")
	}
	state := releaseState{}
	if raw := r.Machine.Status.LastKnownState; raw != "" && !state.decode(raw) {
		// Returning empty state on failure would let a retry start over.
		return &mcm.DeleteMachineResponse{LastKnownState: "invalid"}, status.Error(codes.FailedPrecondition, "invalid release state")
	}
	reply := &mcm.DeleteMachineResponse{}
	err := d.release(ctx, r, &state)
	if err != nil && state.observed() {
		reply.LastKnownState = state.encode()
	}
	return reply, err
}

func (d *Driver) release(ctx context.Context, r *mcm.DeleteMachineRequest, state *releaseState) error {
	scope, err := d.scope(r.MachineClass, r.Secret)
	if err != nil {
		return err
	}
	owner, err := scope.identity(r.Machine)
	if err != nil {
		return err
	}
	id := provider.ID(scope.ns, owner.Name, owner.UID)
	if state.Version == 0 {
		*state = releaseState{Version: 1, ProviderID: id, ClusterID: owner.ClusterID}
	} else if state.ProviderID != id || state.ClusterID != owner.ClusterID {
		return status.Error(codes.FailedPrecondition, "release state belongs to another Machine or Shoot")
	}
	creds, err := provider.Bootstrap(r.Secret)
	if err != nil {
		return status.Error(codes.InvalidArgument, err.Error())
	}
	store, err := d.repository(creds)
	if err != nil {
		return err
	}
	// MCM treats even retryable errors as a failed operation. Give Central
	// time to finalize all three objects before asking MCM for another try.
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	source, err := scope.readDisks(ctx, owner, creds.Repository, state)
	if err != nil {
		return err
	}
	machines := scope.client.ComputeV1alpha1().Machines(scope.ns)
	if err := remove(ctx, machines, owner, releaseTarget{name: owner.Name, id: &state.Machine}); err != nil {
		return err
	}

	// A Volume's image reference is immutable. Keep the first digest in
	// this call even if finalization outlasts both the disk and its tag.
	if _, err := scope.readDisks(ctx, owner, creds.Repository, state); err != nil {
		return err
	}
	return scope.releaseDisks(ctx, owner, store, source, state)
}

// Check the disks before asking Central to delete the Machine and again
// after its finalizers complete. The same names can carry new UIDs.
func (s *scope) readDisks(ctx context.Context, owner provider.Identity, repo string, state *releaseState) (string, error) {
	volumes := s.client.StorageV1alpha1().Volumes(s.ns)
	read := func(role string, id *releaseID) (*storage.Volume, error) {
		v, err := volumes.Get(ctx, owner.VolumeName(role), metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			id.gone()
			return nil, nil
		}
		if err != nil {
			return nil, centralError(err, "checking "+role+" Volume")
		}
		if !owner.Owns(v.Labels) {
			return nil, id.foreign(v, owner)
		}
		return v, id.observe(v)
	}
	if _, err := read("root", &state.Root); err != nil {
		return "", err
	}
	bootstrap, err := read("bootstrap", &state.Bootstrap)
	if err != nil || bootstrap == nil {
		return "", err
	}
	return bootstrapReference(bootstrap, owner, repo)
}

func (s *scope) releaseDisks(ctx context.Context, owner provider.Identity, store Bootstrap, source string, state *releaseState) error {
	machines := s.client.ComputeV1alpha1().Machines(s.ns)
	volumes := s.client.StorageV1alpha1().Volumes(s.ns)
	// Central assigns disk holders separately. A same-name replacement
	// may already reference our disks before it appears as their holder.
	// Recheck the Machine last, immediately before each destructive write.
	disks := []releaseTarget{
		{name: owner.VolumeName("bootstrap"), id: &state.Bootstrap},
		{name: owner.VolumeName("root"), id: &state.Root},
	}
	checkReleased := func() error {
		for _, disk := range disks {
			if !disk.id.Absent {
				continue
			}
			if err := confirmRelease(ctx, volumes, owner, disk.name); err != nil {
				return err
			}
		}
		return confirmRelease(ctx, machines, owner, owner.Name)
	}
	if err := checkReleased(); err != nil {
		return err
	}
	// Keep the disks discoverable in ListMachines until the registry has
	// accepted cleanup, even when MCM is collecting an orphan.
	if err := store.Delete(ctx, owner, source); err != nil {
		return status.Error(codes.Unavailable, "removing bootstrap manifest")
	}
	for _, disk := range disks {
		if disk.id.Absent {
			continue
		}
		disk.beforeDelete = checkReleased
		if err := remove(ctx, volumes, owner, disk); err != nil {
			return err
		}
	}
	return checkReleased()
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

type releaseTarget struct {
	name         string
	id           *releaseID
	beforeDelete func() error
}

// A successful DELETE can leave finalizers running. Only a fresh read
// can confirm release. Never issue a second DELETE after acceptance.
func remove[T metav1.Object](ctx context.Context, c resources[T], owner provider.Identity, target releaseTarget) error {
	name := target.name
	var conflictedVersion string
	observed, accepted := false, false
	for ctx.Err() == nil {
		obj, err := c.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			target.id.gone()
			return nil
		}
		if err != nil {
			return centralError(err, "reading "+name+" before deletion")
		}
		if !owner.Owns(obj.GetLabels()) {
			if observed {
				return status.Error(codes.Aborted, "identity changed during release of "+name)
			}
			return target.id.foreign(obj, owner)
		}
		if err := target.id.observe(obj); err != nil {
			return err
		}
		observed = true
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

func (id *releaseID) foreign(obj metav1.Object, owner provider.Identity) error {
	if id.UID != "" && id.UID == obj.GetUID() {
		return status.Error(codes.Aborted, "ownership changed during release of "+obj.GetName())
	}
	// A foreign object at the first read means the owned one is
	// absent, even if a disk reference still prevents cleanup.
	if id.UID == "" {
		id.gone()
	}
	return checkReplacement(obj, owner, obj.GetName())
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
