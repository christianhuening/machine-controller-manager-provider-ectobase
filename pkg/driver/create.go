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

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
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
	ns, name, uid, s := scope.ns, owner.Name, owner.UID, scope.spec
	data := r.Secret.Data["userData"]
	if len(data) == 0 || len(data) > 1<<20 {
		return nil, status.Error(codes.InvalidArgument, "require resolved userData up to 1 MiB")
	}
	for _, placeholder := range []string{"<<BOOTSTRAP_TOKEN>>", "<<MACHINE_NAME>>"} {
		if bytes.Contains(data, []byte(placeholder)) || bytes.Contains(data, []byte(url.QueryEscape(placeholder))) {
			return nil, status.Error(codes.InvalidArgument, "unresolved MCM userData placeholder")
		}
	}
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
	old, err := scope.client.ComputeV1alpha1().Machines(ns).Get(ctx, name, metav1.GetOptions{})
	switch {
	case apierrors.IsNotFound(err):
		old = nil
	case err != nil:
		return nil, centralError(err, "checking central Machine name")
	case !matchesMachine(owner, vm, old):
		return nil, status.Error(codes.AlreadyExists, "incompatible central Machine")
	}
	if err := scope.checkNetwork(ctx); err != nil {
		return nil, err
	}
	// The root is our durable record before publishing any bootstrap credentials.
	root := disk{role: "root", image: s.Image, pullSecret: s.ImagePullSecret, size: s.RootSize}
	rootVolume, err := scope.ensureVolume(ctx, owner, meta, root, old)
	if err != nil {
		return nil, err
	}
	ref, existing, err := scope.bootstrapSource(ctx, owner, creds.Repository)
	if err != nil {
		return nil, err
	}
	if ref == "" {
		if old != nil {
			return nil, status.Error(codes.FailedPrecondition, "existing Machine has no bootstrap Volume")
		}
		ref, err = store.Publish(ctx, owner, data)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "publishing config drive to private registry")
		}
	}
	config := disk{role: "bootstrap", image: ref, pullSecret: creds.PullSecret, size: resource.MustParse("2Mi"), existing: existing}
	configVolume, err := scope.ensureVolume(ctx, owner, meta, config, old)
	if err != nil {
		return nil, err
	}
	// The upload can outlast a disk or its ownership. Confirm both
	// bindings before the final network check and Machine request.
	for _, want := range []*storage.Volume{rootVolume, configVolume} {
		live, err := scope.client.StorageV1alpha1().Volumes(ns).Get(ctx, want.Name, metav1.GetOptions{})
		if err != nil {
			return nil, centralError(err, "checking disk before Machine creation")
		}
		if err := checkVolume(owner, want, live, old); err != nil {
			return nil, err
		}
	}
	if err := scope.checkNetwork(ctx); err != nil {
		return nil, err
	}
	if err := scope.requestMachine(ctx, owner, vm, old); err != nil {
		return nil, err
	}
	return &mcm.CreateMachineResponse{NodeName: name, ProviderID: provider.ID(ns, name, uid)}, nil
}

func matchesMachine(owner provider.Identity, want, live *compute.Machine) bool {
	return live.DeletionTimestamp == nil && owner.Owns(live.Labels) && equality.Semantic.DeepEqual(live.Spec, want.Spec)
}

// A retry after a lost response must confirm the same VM. Never issue a
// new create under a Machine that disappeared during this attempt.
func (s *scope) requestMachine(ctx context.Context, owner provider.Identity, want, old *compute.Machine) error {
	machines := s.client.ComputeV1alpha1().Machines(s.ns)
	if old == nil {
		_, err := machines.Create(ctx, want, metav1.CreateOptions{})
		if err == nil {
			return nil
		}
		if !apierrors.IsAlreadyExists(err) {
			return centralError(err, "creating central Machine")
		}
	}
	live, err := machines.Get(ctx, owner.Name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) || err == nil && old != nil && old.UID != live.UID {
		return status.Error(codes.Aborted, "central Machine changed during provisioning")
	}
	if err != nil {
		return centralError(err, "confirming existing central Machine")
	}
	if !matchesMachine(owner, want, live) {
		return status.Error(codes.AlreadyExists, "incompatible central Machine")
	}
	return nil
}

type disk struct {
	role, image, pullSecret string
	size                    resource.Quantity
	existing                *storage.Volume // The bootstrap disk that supplied a digest on retry.
}

func (s *scope) bootstrapSource(ctx context.Context, owner provider.Identity, repo string) (string, *storage.Volume, error) {
	v, err := s.client.StorageV1alpha1().Volumes(s.ns).Get(ctx, owner.VolumeName("bootstrap"), metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", nil, nil
	}
	if err != nil {
		return "", nil, centralError(err, "checking bootstrap Volume")
	}
	if owner.Owns(v.Labels) && v.Spec.Source != nil && v.Spec.Source.Image != nil {
		ref := v.Spec.Source.Image.Reference
		if _, err := ociref.Parse(ref); err == nil && strings.HasPrefix(ref, repo+"@sha256:") {
			return ref, v, nil
		}
	}
	return "", nil, status.Error(codes.AlreadyExists, "incompatible bootstrap Volume")
}

func (s *scope) ensureVolume(ctx context.Context, owner provider.Identity, meta metav1.ObjectMeta, d disk, old *compute.Machine) (*storage.Volume, error) {
	img := &storage.OCIImageSource{Reference: d.image}
	if d.pullSecret != "" {
		img.PullSecretRef = &storage.LocalObjectReference{Name: d.pullSecret}
	}
	v := &storage.Volume{ObjectMeta: meta, Spec: storage.VolumeSpec{
		VolumeClassRef: storage.LocalObjectReference{Name: s.spec.VolumeClass},
		Size:           d.size, Source: &storage.VolumeSource{Image: img},
	}}
	v.Name = owner.VolumeName(d.role)
	current := d.existing
	if current == nil {
		volumes := s.client.StorageV1alpha1().Volumes(s.ns)
		var err error
		if old == nil {
			current, err = volumes.Create(ctx, v, metav1.CreateOptions{})
		}
		if old != nil || apierrors.IsAlreadyExists(err) {
			current, err = volumes.Get(ctx, v.Name, metav1.GetOptions{})
			if old != nil && apierrors.IsNotFound(err) {
				return nil, status.Error(codes.FailedPrecondition, "existing Machine has no "+d.role+" Volume")
			}
		}
		if err != nil {
			return nil, centralError(err, "preparing "+d.role+" Volume")
		}
	}
	// Retain the requested import, class and size along with the observed
	// UID. Status and resourceVersion may legitimately change during import.
	v.UID = current.UID
	if err := checkVolume(owner, v, current, old); err != nil {
		return nil, err
	}
	return v, nil
}

func checkVolume(owner provider.Identity, want, live *storage.Volume, old *compute.Machine) error {
	if live.UID == "" || live.UID != want.UID || live.Namespace != want.Namespace || live.Name != want.Name {
		return status.Error(codes.Aborted, "disk identity changed during provisioning")
	}
	if live.DeletionTimestamp != nil || !owner.Owns(live.Labels) || live.Spec.VolumeClassRef != want.Spec.VolumeClassRef ||
		live.Spec.Size.Cmp(want.Spec.Size) != 0 || !equality.Semantic.DeepEqual(live.Spec.Source, want.Spec.Source) {
		return status.Error(codes.AlreadyExists, "incompatible Volume "+want.Name)
	}
	if holder := live.Status.Holder; holder != nil && (old == nil || old.UID == "" || holder.UID != old.UID || holder.Name != old.Name) {
		return status.Error(codes.FailedPrecondition, "disk held by another central Machine")
	}
	return nil
}
