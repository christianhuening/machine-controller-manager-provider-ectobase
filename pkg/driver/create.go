// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"bytes"
	"context"
	"net/url"
	"strings"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/ociref"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

func (d *Driver) CreateMachine(ctx context.Context, r *mcm.CreateMachineRequest) (*mcm.CreateMachineResponse, error) {
	if r == nil || r.Machine == nil || r.Machine.Spec.ProviderID != "" {
		return nil, status.Error(codes.InvalidArgument, "require a new Machine without provider ID")
	}
	scope, err := d.scope(r.MachineClass, r.Secret)
	if err != nil {
		return nil, err
	}
	// Check only at creation so an older class can still be cleaned up.
	if len(scope.spec.CellSelector) == 0 {
		return nil, status.Error(codes.InvalidArgument, "require a non-empty cellSelector for the advertised zone")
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

	data := r.Secret.Data["userData"]
	if len(data) == 0 || len(data) > 1<<20 {
		return nil, status.Error(codes.InvalidArgument, "require resolved userData up to 1 MiB")
	}
	for _, placeholder := range []string{"<<BOOTSTRAP_TOKEN>>", "<<MACHINE_NAME>>"} {
		if bytes.Contains(data, []byte(placeholder)) || bytes.Contains(data, []byte(url.QueryEscape(placeholder))) {
			return nil, status.Error(codes.InvalidArgument, "unresolved MCM userData placeholder")
		}
	}
	plan := scope.plan(owner, creds)
	machines := scope.client.ComputeV1alpha1().Machines(scope.ns)
	existingVM, err := machines.Get(ctx, owner.Name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		err = plan.create(ctx, store, data)
	case err != nil:
		err = centralError(err, "checking central Machine name")
	default:
		err = plan.adopt(ctx, existingVM)
	}
	if err != nil {
		return nil, err
	}
	return &mcm.CreateMachineResponse{NodeName: owner.Name, ProviderID: provider.ID(scope.ns, owner.Name, owner.UID)}, nil
}

// A plan belongs to one create or adoption attempt. The desired objects
// carry the first observed disk UIDs through publication and final checks.
type machinePlan struct {
	scope           *scope
	owner           provider.Identity
	vm              *compute.Machine
	root, bootstrap *storage.Volume
	repository      string
}

func (sc *scope) plan(owner provider.Identity, creds *provider.BootstrapCredentials) *machinePlan {
	ns, name, uid, s := sc.ns, owner.Name, owner.UID, sc.spec
	meta := metav1.ObjectMeta{Name: name, Namespace: ns, Labels: map[string]string{
		provider.MachineLabel: name, provider.UIDLabel: uid, provider.ClusterLabel: s.ClusterID, provider.ZoneLabel: s.Zone, provider.RegionLabel: s.Region,
	}}
	vm := &compute.Machine{ObjectMeta: meta, Spec: compute.MachineSpec{
		Power: compute.PowerOn, MachineClassRef: compute.LocalObjectReference{Name: s.MachineClass},
		CellSelector: &metav1.LabelSelector{MatchLabels: s.CellSelector},
		Interfaces: []compute.MachineInterface{{Name: "net0", Attachment: compute.NetworkAttachmentSource{
			ClassName: s.NetworkClass, Ref: &compute.TypedObjectReference{APIGroup: "evpn.ectobase.dev", Kind: "Network", Name: s.Network},
		}}},
	}}
	for _, role := range []string{"root", "bootstrap"} {
		vm.Spec.Volumes = append(vm.Spec.Volumes, compute.MachineVolume{Name: role, VolumeRef: compute.LocalObjectReference{Name: owner.VolumeName(role)}})
	}
	disk := func(role, image, pullSecret string, size resource.Quantity) *storage.Volume {
		src := &storage.OCIImageSource{Reference: image}
		if pullSecret != "" {
			src.PullSecretRef = &storage.LocalObjectReference{Name: pullSecret}
		}
		v := &storage.Volume{ObjectMeta: meta, Spec: storage.VolumeSpec{
			VolumeClassRef: storage.LocalObjectReference{Name: s.VolumeClass},
			Size:           size, Source: &storage.VolumeSource{Image: src},
		}}
		v.Name = owner.VolumeName(role)
		return v
	}
	return &machinePlan{scope: sc, owner: owner, vm: vm, repository: creds.Repository,
		root:      disk("root", s.Image, s.ImagePullSecret, s.RootSize),
		bootstrap: disk("bootstrap", "", creds.PullSecret, resource.MustParse("2Mi")),
	}
}

func (p *machinePlan) create(ctx context.Context, store Bootstrap, data []byte) error {
	if err := p.scope.checkNetwork(ctx); err != nil {
		return err
	}
	// Keep the root discoverable before publishing any credentials.
	if err := p.ensureVolume(ctx, p.root); err != nil {
		return err
	}
	ref, existing, err := p.scope.bootstrapSource(ctx, p.owner, p.repository)
	if err != nil {
		return err
	}
	if existing == nil {
		ref, err = store.Publish(ctx, p.owner, data)
		if err != nil {
			return status.Error(codes.Unavailable, "publishing config drive to private registry")
		}
	}
	p.bootstrap.Spec.Source.Image.Reference = ref
	if existing == nil {
		err = p.ensureVolume(ctx, p.bootstrap)
	} else {
		err = p.checkVolume(p.bootstrap, existing, nil)
	}
	if err != nil {
		return err
	}
	if err := p.checkBindings(ctx, nil); err != nil {
		return err
	}
	machines := p.scope.client.ComputeV1alpha1().Machines(p.scope.ns)
	_, err = machines.Create(ctx, p.vm, metav1.CreateOptions{})
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return centralError(err, "creating central Machine")
	}
	vm, err := machines.Get(ctx, p.owner.Name, metav1.GetOptions{})
	if err != nil {
		return centralError(err, "reading Machine after create conflict")
	}
	return p.adopt(ctx, vm)
}

// Both a direct CreateMachine retry and MCM's initial GetMachineStatus
// can adopt a VM. This path only reads Central. Never replace a missing
// disk or republish user data beneath a live Machine.
func (p *machinePlan) adopt(ctx context.Context, existingVM *compute.Machine) error {
	if !p.matches(existingVM) {
		return status.Error(codes.AlreadyExists, "incompatible central Machine")
	}
	root, err := p.scope.client.StorageV1alpha1().Volumes(p.scope.ns).Get(ctx, p.root.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return status.Error(codes.FailedPrecondition, "existing Machine has no root Volume")
	}
	if err != nil {
		return centralError(err, "checking existing root Volume")
	}
	if err := p.checkVolume(p.root, root, existingVM); err != nil {
		return err
	}
	ref, bootstrap, err := p.scope.bootstrapSource(ctx, p.owner, p.repository)
	if err != nil {
		return err
	}
	if bootstrap == nil {
		return status.Error(codes.FailedPrecondition, "existing Machine has no bootstrap Volume")
	}
	if p.bootstrap.Spec.Source.Image.Reference == "" {
		p.bootstrap.Spec.Source.Image.Reference = ref
	}
	if err := p.checkVolume(p.bootstrap, bootstrap, existingVM); err != nil {
		return err
	}
	if err := p.checkBindings(ctx, existingVM); err != nil {
		return err
	}
	live, err := p.scope.client.ComputeV1alpha1().Machines(p.scope.ns).Get(ctx, p.owner.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || (err == nil && existingVM.UID != live.UID) {
		return status.Error(codes.Aborted, "central Machine changed during provisioning")
	}
	if err != nil {
		return centralError(err, "confirming existing central Machine")
	}
	if !p.matches(live) {
		return status.Error(codes.AlreadyExists, "incompatible central Machine")
	}
	return nil
}

func (p *machinePlan) matches(live *compute.Machine) bool {
	return live.DeletionTimestamp == nil && p.owner.Owns(live.Labels) && equality.Semantic.DeepEqual(live.Spec, p.vm.Spec)
}

func (s *scope) bootstrapSource(ctx context.Context, owner provider.Identity, repo string) (string, *storage.Volume, error) {
	v, err := s.client.StorageV1alpha1().Volumes(s.ns).Get(ctx, owner.VolumeName("bootstrap"), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, centralError(err, "checking bootstrap Volume")
	}
	ref, err := bootstrapReference(v, owner, repo)
	if err != nil {
		return "", nil, err
	}
	return ref, v, nil
}

func bootstrapReference(v *storage.Volume, owner provider.Identity, repo string) (string, error) {
	if v == nil {
		return "", nil
	}
	if owner.Owns(v.Labels) && v.Spec.Source != nil && v.Spec.Source.Image != nil {
		ref := v.Spec.Source.Image.Reference
		if _, err := ociref.Parse(ref); err == nil && strings.HasPrefix(ref, repo+"@sha256:") {
			return ref, nil
		}
	}
	return "", status.Error(codes.AlreadyExists, "incompatible bootstrap Volume")
}

func (p *machinePlan) ensureVolume(ctx context.Context, want *storage.Volume) error {
	volumes := p.scope.client.StorageV1alpha1().Volumes(p.scope.ns)
	current, err := volumes.Create(ctx, want, metav1.CreateOptions{})
	if apierrors.IsAlreadyExists(err) {
		current, err = volumes.Get(ctx, want.Name, metav1.GetOptions{})
	}
	if err != nil {
		return centralError(err, "preparing Volume "+want.Name)
	}
	return p.checkVolume(want, current, nil)
}

// Publication and concurrent imports can outlast the first observation.
// Check both disks again immediately before the final network check.
func (p *machinePlan) checkBindings(ctx context.Context, existingVM *compute.Machine) error {
	volumes := p.scope.client.StorageV1alpha1().Volumes(p.scope.ns)
	for _, want := range []*storage.Volume{p.root, p.bootstrap} {
		live, err := volumes.Get(ctx, want.Name, metav1.GetOptions{})
		if err != nil {
			return centralError(err, "confirming disk before Machine handoff")
		}
		if err := p.checkVolume(want, live, existingVM); err != nil {
			return err
		}
	}
	return p.scope.checkNetwork(ctx)
}

func (p *machinePlan) checkVolume(want, live *storage.Volume, existingVM *compute.Machine) error {
	if want.UID == "" {
		want.UID = live.UID
	}
	if live.UID == "" || live.UID != want.UID || live.Namespace != want.Namespace || live.Name != want.Name {
		return status.Error(codes.Aborted, "disk identity changed during provisioning")
	}
	if live.DeletionTimestamp != nil || !p.owner.Owns(live.Labels) || !equality.Semantic.DeepEqual(effectiveSpec(live.Spec), effectiveSpec(want.Spec)) {
		return status.Error(codes.AlreadyExists, "incompatible Volume "+want.Name)
	}
	if holder := live.Status.Holder; holder != nil && (existingVM == nil || existingVM.UID == "" || holder.UID != existingVM.UID || holder.Name != existingVM.Name) {
		return status.Error(codes.FailedPrecondition, "disk held by another central Machine")
	}
	return nil
}

// Central's default mode is SingleWriter. Absent and empty pool selectors
// both allow placement in any compatible pool.
func effectiveSpec(spec storage.VolumeSpec) storage.VolumeSpec {
	if spec.AccessMode == "" {
		spec.AccessMode = storage.AccessModeSingleWriter
	}
	if sel := spec.VolumePoolSelector; sel != nil && len(sel.MatchLabels) == 0 && len(sel.MatchExpressions) == 0 {
		spec.VolumePoolSelector = nil
	}
	return spec
}
