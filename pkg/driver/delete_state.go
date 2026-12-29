// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"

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
	Absent bool      `json:"absent,omitempty"`
	UID    types.UID `json:"uid,omitempty"`
}

func absentResource() deletionResource { return deletionResource{Absent: true} }

func presentResource(uid types.UID) (deletionResource, error) {
	if uid == "" {
		return deletionResource{}, status.Error(codes.Unavailable, "central resource has no UID")
	}
	return deletionResource{UID: uid}, nil
}

func (r deletionResource) valid() bool {
	return r.Absent && r.UID == "" || !r.Absent && r.UID != ""
}

type deletionState struct {
	Owner     string           `json:"owner"`
	Machine   deletionResource `json:"machine"`
	Root      deletionResource `json:"root"`
	Bootstrap deletionResource `json:"bootstrap"`
}

func (s deletionState) valid() bool {
	return s.Owner != "" && s.Machine.valid() && s.Root.valid() && s.Bootstrap.valid()
}

type deletionSnapshot struct {
	Machine, Root, Bootstrap deletionResource
	bootstrap                *storage.Volume
}

// deletionPlan carries the identities that MCM persists between retries.
// Present resources may disappear, but an absent or different object cannot
// become eligible for deletion.
type deletionPlan struct {
	scope    *scope
	owner    provider.Identity
	response *mcm.DeleteMachineResponse
	state    deletionState

	bootstrap *storage.Volume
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

func newDeletionPlan(ctx context.Context, s *scope, owner provider.Identity, raw string, response *mcm.DeleteMachineResponse) (*deletionPlan, error) {
	state, replay, err := decodeDeletionState(raw)
	if err != nil {
		return nil, err
	}
	wantOwner := deletionOwner(s.ns, owner)
	if replay && state.Owner != wantOwner {
		return nil, status.Error(codes.FailedPrecondition, "deletion state belongs to another Machine")
	}
	p := &deletionPlan{scope: s, owner: owner, response: response, state: state}
	current, err := p.observe(ctx)
	if err != nil {
		return nil, err
	}
	if !replay {
		p.state = deletionState{
			Owner: wantOwner, Machine: current.Machine,
			Root: current.Root, Bootstrap: current.Bootstrap,
		}
		p.use(current)
		return p, p.sync()
	}
	if err := p.accept(current); err != nil {
		return nil, err
	}
	return p, nil
}

func (p *deletionPlan) observe(ctx context.Context) (deletionSnapshot, error) {
	var out deletionSnapshot
	machines := p.scope.client.ComputeV1alpha1().Machines(p.scope.ns)
	vm, err := machines.Get(ctx, p.owner.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		out.Machine = absentResource()
	} else if err != nil {
		return out, centralError(err, "checking central Machine identity")
	} else if !p.owner.Owns(vm.Labels) {
		if err := checkReplacement(vm, p.owner, vm.Name); err != nil {
			return out, err
		}
		if p.state.Machine.valid() && !p.state.Machine.Absent {
			return out, status.Error(codes.Aborted, "central Machine identity changed during deletion")
		}
		out.Machine = absentResource()
	} else {
		out.Machine, err = presentResource(vm.UID)
		if err != nil {
			return out, err
		}
	}

	volumes := p.scope.client.StorageV1alpha1().Volumes(p.scope.ns)
	readVolume := func(role string) (deletionResource, *storage.Volume, error) {
		name := p.owner.VolumeName(role)
		v, err := volumes.Get(ctx, name, metav1.GetOptions{})
		if apierrors.IsNotFound(err) {
			return absentResource(), nil, nil
		}
		if err != nil {
			return deletionResource{}, nil, centralError(err, "checking "+role+" Volume identity")
		}
		if !p.owner.Owns(v.Labels) {
			return deletionResource{}, nil, checkReplacement(v, p.owner, name)
		}
		identity, err := presentResource(v.UID)
		return identity, v, err
	}
	if out.Root, _, err = readVolume("root"); err != nil {
		return out, err
	}
	if out.Bootstrap, out.bootstrap, err = readVolume("bootstrap"); err != nil {
		return out, err
	}
	return out, nil
}

func advanceDeletion(want *deletionResource, got deletionResource, name string) error {
	if want.Absent {
		if got.Absent {
			return nil
		}
		return status.Error(codes.Aborted, name+" reappeared during deletion")
	}
	if got.Absent {
		*want = absentResource()
		return nil
	}
	if want.UID != got.UID {
		return status.Error(codes.Aborted, name+" identity changed during deletion")
	}
	return nil
}

func (p *deletionPlan) accept(current deletionSnapshot) error {
	next := p.state
	if err := advanceDeletion(&next.Machine, current.Machine, "central Machine"); err != nil {
		return err
	}
	if err := advanceDeletion(&next.Root, current.Root, "root Volume"); err != nil {
		return err
	}
	if err := advanceDeletion(&next.Bootstrap, current.Bootstrap, "bootstrap Volume"); err != nil {
		return err
	}
	p.state = next
	p.use(current)
	return p.sync()
}

func (p *deletionPlan) use(current deletionSnapshot) {
	p.bootstrap = current.bootstrap
}

func (p *deletionPlan) refresh(ctx context.Context) error {
	current, err := p.observe(ctx)
	if err != nil {
		return err
	}
	return p.accept(current)
}

type deletionRole uint8

const (
	deletionMachine deletionRole = iota
	deletionRoot
	deletionBootstrap
)

func (p *deletionPlan) identity(role deletionRole) deletionResource {
	switch role {
	case deletionMachine:
		return p.state.Machine
	case deletionRoot:
		return p.state.Root
	default:
		return p.state.Bootstrap
	}
}

func (p *deletionPlan) markAbsent(role deletionRole) error {
	identity := p.identity(role)
	if identity.Absent {
		return nil
	}
	switch role {
	case deletionMachine:
		p.state.Machine = absentResource()
	case deletionRoot:
		p.state.Root = absentResource()
	default:
		p.state.Bootstrap = absentResource()
		p.bootstrap = nil
	}
	return p.sync()
}
