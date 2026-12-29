// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	strictjson "sigs.k8s.io/json"

	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

const (
	deleteStateFamily = "ectobase.dev/delete/"
	deleteStatePrefix = deleteStateFamily + "v1:"
)

type deletionResource struct {
	Unread bool      `json:"unread,omitempty"`
	Absent bool      `json:"absent,omitempty"`
	UID    types.UID `json:"uid,omitempty"`
}

func absentResource() deletionResource { return deletionResource{Absent: true} }

func (r deletionResource) valid() bool {
	if r.Unread {
		return !r.Absent && r.UID == ""
	}
	return r.Absent == (r.UID == "")
}

// A foreign object rules out adopting an owned object there later. It
// cannot prove that a previously observed UID is gone (labels can change).
func (r *deletionResource) observeForeign() {
	if r.Unread {
		*r = absentResource()
	}
}

func (r *deletionResource) observeUID(uid types.UID, name string) error {
	switch {
	case uid == "":
		return status.Error(codes.Unavailable, "central resource has no UID")
	case r.Absent:
		return status.Error(codes.Aborted, name+" reappeared during deletion")
	case !r.Unread && r.UID != uid:
		return status.Error(codes.Aborted, name+" identity changed during deletion")
	}
	*r = deletionResource{UID: uid}
	return nil
}

type deletionState struct {
	Owner     string           `json:"owner"`
	Machine   deletionResource `json:"machine"`
	Root      deletionResource `json:"root"`
	Bootstrap deletionResource `json:"bootstrap"`
}

func (s deletionState) valid() bool {
	if s.Machine.Unread && s.Root.Unread && s.Bootstrap.Unread {
		return false
	}
	return s.Owner != "" && s.Machine.valid() && s.Root.valid() && s.Bootstrap.valid()
}

// deletionPlan carries the identities that MCM persists between retries.
// Present resources may disappear, but an absent or different object cannot
// become eligible for deletion.
type deletionPlan struct {
	scope    *scope
	owner    provider.Identity
	response *mcm.DeleteMachineResponse
	state    deletionState

	machine         releaseTarget[*compute.Machine]
	root, bootstrap releaseTarget[*storage.Volume]
}

func deletionOwner(ns string, owner provider.Identity) string {
	sum := sha256.Sum256([]byte(strings.Join([]string{ns, owner.Name, owner.UID, owner.ClusterID}, "\x00")))
	return hex.EncodeToString(sum[:])
}

func decodeDeletionState(raw string) (deletionState, bool, error) {
	if !strings.HasPrefix(raw, deleteStateFamily) {
		return deletionState{}, false, nil
	}
	if !strings.HasPrefix(raw, deleteStatePrefix) {
		return deletionState{}, true, status.Error(codes.FailedPrecondition, "unsupported ectobase deletion state")
	}
	var state deletionState
	strict, err := strictjson.UnmarshalStrict([]byte(strings.TrimPrefix(raw, deleteStatePrefix)), &state)
	if err != nil || len(strict) != 0 || !state.valid() {
		return deletionState{}, true, status.Error(codes.InvalidArgument, "invalid ectobase deletion state")
	}
	return state, true, nil
}

func (p *deletionPlan) sync() error {
	raw, err := json.Marshal(p.state)
	if err != nil {
		return status.Error(codes.Internal, "encoding deletion state")
	}
	p.response.LastKnownState = deleteStatePrefix + string(raw)
	return nil
}

func newDeletionPlan(ctx context.Context, s *scope, owner provider.Identity, response *mcm.DeleteMachineResponse) (*deletionPlan, error) {
	state, replay, err := decodeDeletionState(response.LastKnownState)
	if err != nil {
		return nil, err
	}
	wantOwner := deletionOwner(s.ns, owner)
	if replay && state.Owner != wantOwner {
		return nil, status.Error(codes.FailedPrecondition, "deletion state belongs to another Machine")
	}
	if !replay {
		unread := deletionResource{Unread: true}
		state = deletionState{Owner: wantOwner, Machine: unread, Root: unread, Bootstrap: unread}
	}
	p := &deletionPlan{scope: s, owner: owner, response: response, state: state}
	p.machine = releaseTarget[*compute.Machine]{name: owner.Name, saved: &p.state.Machine}
	p.root = releaseTarget[*storage.Volume]{name: owner.VolumeName("root"), saved: &p.state.Root}
	p.bootstrap = releaseTarget[*storage.Volume]{name: owner.VolumeName("bootstrap"), saved: &p.state.Bootstrap}
	return p, p.refresh(ctx)
}

func (p *deletionPlan) refresh(ctx context.Context) error {
	// If a later read fails, return the identities already learned. An
	// explicit unread slot is distinct from a missing or malformed field.
	before := p.state
	err := p.observe(ctx)
	if before != p.state {
		if syncErr := p.sync(); syncErr != nil {
			return syncErr
		}
	}
	return err
}

func (p *deletionPlan) observeVolume(ctx context.Context, disk *releaseTarget[*storage.Volume]) error {
	volumes := p.scope.client.StorageV1alpha1().Volumes(p.scope.ns)
	v, err := volumes.Get(ctx, disk.name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		disk.latest = nil
		*disk.saved = absentResource()
		return nil
	}
	if err != nil {
		return centralError(err, "checking Volume identity for "+disk.name)
	}
	if !p.owner.Owns(v.Labels) {
		disk.saved.observeForeign()
		return checkReplacement(v, p.owner, disk.name)
	}
	disk.latest = v
	return disk.saved.observeUID(v.UID, disk.name)
}

func (p *deletionPlan) observe(ctx context.Context) error {
	if err := p.observeVolume(ctx, &p.root); err != nil {
		return err
	}
	if err := p.observeVolume(ctx, &p.bootstrap); err != nil {
		return err
	}

	// Check for a replacement referencing these disks as close as possible
	// to deletion. Central may not have published a holder yet.
	machines := p.scope.client.ComputeV1alpha1().Machines(p.scope.ns)
	vm, err := machines.Get(ctx, p.machine.name, metav1.GetOptions{})
	p.machine.latest = vm
	if apierrors.IsNotFound(err) {
		p.state.Machine = absentResource()
		return nil
	}
	if err != nil {
		return centralError(err, "checking central Machine identity")
	}
	if !p.owner.Owns(vm.Labels) {
		p.state.Machine.observeForeign()
		if err := checkReplacement(vm, p.owner, vm.Name); err != nil {
			return err
		}
		if p.state.Machine.UID != "" {
			return status.Error(codes.Aborted, "central Machine identity changed during deletion")
		}
		return nil
	}
	return p.state.Machine.observeUID(vm.UID, "central Machine")
}
