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
	old, err := scope.client.ComputeV1alpha1().Machines(ns).Get(ctx, name, metav1.GetOptions{})
	if err == nil && (!owner.Owns(old.Labels) || old.DeletionTimestamp != nil) {
		return nil, status.Error(codes.AlreadyExists, "incompatible central Machine")
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, centralError(err, "checking central Machine name")
	}
	if err := scope.checkNetwork(ctx); err != nil {
		return nil, err
	}
	// The root is our durable record before publishing any bootstrap credentials.
	root := disk{role: "root", image: s.Image, pullSecret: s.ImagePullSecret, size: s.RootSize}
	if err := scope.ensureVolume(ctx, owner, meta, root); err != nil {
		return nil, err
	}
	ref, _, err := scope.bootstrapSource(ctx, owner, creds.Repository)
	if err != nil {
		return nil, err
	}
	if ref == "" {
		ref, err = store.Publish(ctx, owner, data)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "publishing config drive to private registry")
		}
	}
	config := disk{role: "bootstrap", image: ref, pullSecret: creds.PullSecret, size: resource.MustParse("2Mi")}
	if err := scope.ensureVolume(ctx, owner, meta, config); err != nil {
		return nil, err
	}
	for _, role := range []string{"root", "bootstrap"} {
		vm.Spec.Volumes = append(vm.Spec.Volumes, compute.MachineVolume{Name: role, VolumeRef: compute.LocalObjectReference{Name: owner.VolumeName(role)}})
	}
	// Uploads can take time. Central's attachment references carry only a
	// name, so verify the incarnation again immediately before requesting a VM.
	if err := scope.checkNetwork(ctx); err != nil {
		return nil, err
	}
	if _, err := scope.client.ComputeV1alpha1().Machines(ns).Create(ctx, vm, metav1.CreateOptions{}); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, centralError(err, "creating central Machine")
		}
		old, err := scope.client.ComputeV1alpha1().Machines(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, centralError(err, "reading Machine after create conflict")
		}
		if old.DeletionTimestamp != nil || !owner.Owns(old.Labels) || !equality.Semantic.DeepEqual(old.Spec, vm.Spec) {
			return nil, status.Error(codes.AlreadyExists, "incompatible central Machine")
		}
	}
	return &mcm.CreateMachineResponse{NodeName: name, ProviderID: provider.ID(ns, name, uid)}, nil
}

type disk struct {
	role, image, pullSecret string
	size                    resource.Quantity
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

func (s *scope) ensureVolume(ctx context.Context, owner provider.Identity, meta metav1.ObjectMeta, d disk) error {
	img := &storage.OCIImageSource{Reference: d.image}
	if d.pullSecret != "" {
		img.PullSecretRef = &storage.LocalObjectReference{Name: d.pullSecret}
	}
	v := &storage.Volume{ObjectMeta: meta, Spec: storage.VolumeSpec{
		VolumeClassRef: storage.LocalObjectReference{Name: s.spec.VolumeClass},
		Size:           d.size, Source: &storage.VolumeSource{Image: img},
	}}
	v.Name = owner.VolumeName(d.role)
	volumes := s.client.StorageV1alpha1().Volumes(s.ns)
	_, err := volumes.Create(ctx, v, metav1.CreateOptions{})
	if err == nil {
		return nil
	}
	if !apierrors.IsAlreadyExists(err) {
		return centralError(err, "creating "+d.role+" Volume")
	}
	old, err := volumes.Get(ctx, v.Name, metav1.GetOptions{})
	if err != nil {
		return centralError(err, "reading Volume after create conflict")
	}
	if old.DeletionTimestamp != nil || !owner.Owns(old.Labels) || old.Spec.VolumeClassRef != v.Spec.VolumeClassRef ||
		old.Spec.Size.Cmp(v.Spec.Size) != 0 || !equality.Semantic.DeepEqual(old.Spec.Source, v.Spec.Source) {
		return status.Error(codes.AlreadyExists, "incompatible "+d.role+" Volume")
	}
	return nil
}
