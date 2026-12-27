// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"bytes"
	"context"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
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
	owner, err := scope.identity(r.Machine)
	if err != nil {
		return nil, err
	}
	store, err := d.repository(r.Secret)
	if err != nil {
		return nil, err
	}
	ns, name, uid, s := scope.ns, owner.name, owner.uid, scope.spec
	data := r.Secret.Data["userData"]
	if len(data) == 0 || len(data) > 1<<20 || bytes.Contains(data, []byte("<<BOOTSTRAP_TOKEN>>")) || bytes.Contains(data, []byte("<<MACHINE_NAME>>")) {
		return nil, status.Error(codes.InvalidArgument, "require resolved userData up to 1 MiB")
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
	rootSize, err := resource.ParseQuantity(s.RootSize)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid root size")
	}
	old, err := scope.client.ComputeV1alpha1().Machines(ns).Get(ctx, name, metav1.GetOptions{})
	if err == nil && (!owner.owns(old.Labels) || old.DeletionTimestamp != nil) {
		return nil, status.Error(codes.AlreadyExists, "incompatible central Machine")
	}
	if err != nil && !apierrors.IsNotFound(err) {
		return nil, status.Error(codes.Unavailable, "checking central Machine name")
	}
	ref, err := store.Publish(ctx, name, uid, r.Secret.Data["userData"])
	if err != nil {
		return nil, status.Error(codes.Unavailable, "publishing config drive")
	}
	for _, disk := range []struct {
		role, image, pullSecret string
		size                    resource.Quantity
	}{{"root", s.Image, s.ImagePullSecret, rootSize}, {"bootstrap", ref, string(r.Secret.Data["bootstrapPullSecret"]), resource.MustParse("2Mi")}} {
		img := &storage.OCIImageSource{Reference: disk.image}
		if disk.pullSecret != "" {
			img.PullSecretRef = &storage.LocalObjectReference{Name: disk.pullSecret}
		}
		v := &storage.Volume{ObjectMeta: meta, Spec: storage.VolumeSpec{
			VolumeClassRef: storage.LocalObjectReference{Name: s.VolumeClass}, Size: disk.size, Source: &storage.VolumeSource{Image: img},
		}}
		v.Name = owner.disk(disk.role)
		if _, err := scope.client.StorageV1alpha1().Volumes(ns).Create(ctx, v, metav1.CreateOptions{}); err != nil {
			if !apierrors.IsAlreadyExists(err) {
				return nil, status.Error(codes.Unavailable, "creating "+disk.role+" Volume")
			}
			old, err := scope.client.StorageV1alpha1().Volumes(ns).Get(ctx, v.Name, metav1.GetOptions{})
			if err != nil {
				return nil, status.Error(codes.Unavailable, "reading Volume after create conflict")
			}
			if old.DeletionTimestamp != nil || !owner.owns(old.Labels) || old.Spec.VolumeClassRef != v.Spec.VolumeClassRef || old.Spec.Size.Cmp(v.Spec.Size) != 0 || !equality.Semantic.DeepEqual(old.Spec.Source, v.Spec.Source) {
				return nil, status.Error(codes.AlreadyExists, "incompatible "+disk.role+" Volume")
			}
		}
		vm.Spec.Volumes = append(vm.Spec.Volumes, compute.MachineVolume{Name: disk.role, VolumeRef: compute.LocalObjectReference{Name: v.Name}})
	}
	if _, err := scope.client.ComputeV1alpha1().Machines(ns).Create(ctx, vm, metav1.CreateOptions{}); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, status.Error(codes.Unavailable, "creating central Machine")
		}
		old, err := scope.client.ComputeV1alpha1().Machines(ns).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return nil, status.Error(codes.Unavailable, "reading Machine after create conflict")
		}
		if old.DeletionTimestamp != nil || !owner.owns(old.Labels) || !equality.Semantic.DeepEqual(old.Spec, vm.Spec) {
			return nil, status.Error(codes.AlreadyExists, "incompatible central Machine")
		}
	}
	return &mcm.CreateMachineResponse{NodeName: name, ProviderID: provider.ID(ns, name, uid)}, nil
}
