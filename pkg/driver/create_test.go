// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
	"context"
	"fmt"
	"strings"
	"testing"

	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned/fake"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/driver"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

// Assign UIDs as Central would. The client-go tracker normally leaves them empty.
func testCentral() *fake.Clientset {
	c := fake.NewSimpleClientset()
	serial := 0
	c.PrependReactor("create", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
		disk := a.(ktesting.CreateAction).GetObject().(*storage.Volume)
		if disk.UID == "" {
			serial++
			disk.UID = types.UID(fmt.Sprintf("disk-%d", serial))
		}
		return false, nil, nil
	})
	return c
}

type updatingPublisher struct {
	registry
	duringPublish func()
}

func (s updatingPublisher) Publish(ctx context.Context, owner provider.Identity, data []byte) (string, error) {
	s.duringPublish()
	return s.registry.Publish(ctx, owner, data)
}

func TestCreateRefusesRootReplacedWhilePublishingBootstrap(t *testing.T) {
	ctx := t.Context()
	c := testCentral()
	req := request()
	store := updatingPublisher{registry: registry{}, duringPublish: func() {
		volumes := c.StorageV1alpha1().Volumes("tenant")
		list, err := volumes.List(ctx, metav1.ListOptions{})
		if err != nil || len(list.Items) != 1 {
			t.Fatalf("expected only the root during publication: %v", err)
		}
		root := list.Items[0].DeepCopy()
		if err := volumes.Delete(ctx, root.Name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
		root.UID = "replaced-root"
		if _, err := volumes.Create(ctx, root, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}}
	d := driver.WithClients(c, availableNetwork, store)
	_, err := d.CreateMachine(ctx, req)
	wantCode(t, err, codes.Aborted)
	checkDiskOnlyAttempt(t, d, c, req)
}

func checkDiskOnlyAttempt(t *testing.T, d *driver.Driver, c *fake.Clientset, req *mcm.CreateMachineRequest) {
	t.Helper()
	ctx := t.Context()
	machines, err := c.ComputeV1alpha1().Machines("tenant").List(ctx, metav1.ListOptions{})
	if err != nil || len(machines.Items) != 0 {
		t.Fatalf("unexpected VM after disk change: %v", err)
	}
	orphans, err := d.ListMachines(ctx, &mcm.ListMachinesRequest{MachineClass: req.MachineClass, Secret: req.Secret})
	id := provider.ID("tenant", req.Machine.Name, string(req.Machine.UID))
	if err != nil || orphans.MachineList[id] != req.Machine.Name {
		t.Fatalf("remaining owned disks are not discoverable: %v", err)
	}
}

// Apply a concurrent write just after Central produces a CREATE or GET
// response. The driver receives the original copy, as it would over HTTP.
func changeDiskAfterResponse(t *testing.T, c *fake.Clientset, verb, role string, change func(*storage.Volume)) {
	t.Helper()
	var changed bool
	t.Cleanup(func() {
		if !changed {
			t.Error("disk change was not exercised")
		}
	})
	c.PrependReactor(verb, "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
		if changed {
			return false, nil, nil
		}
		var name string
		if verb == "create" {
			disk := a.(ktesting.CreateAction).GetObject().(*storage.Volume)
			name = disk.Name
			if strings.HasSuffix(name, "-"+role) {
				disk.UID = "original-disk"
			}
		} else {
			name = a.(ktesting.GetAction).GetName()
		}
		if !strings.HasSuffix(name, "-"+role) {
			return false, nil, nil
		}
		handled, obj, err := ktesting.ObjectReaction(c.Tracker())(a)
		if !handled || err != nil {
			return handled, obj, err
		}
		changed = true
		live := obj.(*storage.Volume).DeepCopy()
		if change == nil {
			err = c.Tracker().Delete(a.GetResource(), a.GetNamespace(), name)
		} else {
			change(live)
			err = c.Tracker().Update(a.GetResource(), live, a.GetNamespace())
		}
		if err != nil {
			t.Fatal(err)
		}
		return true, obj, nil
	})
}

func TestCreateChecksBothDiskBindingsBeforeVM(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*storage.Volume)
		code   codes.Code
	}{
		{"same-label successor", func(v *storage.Volume) { v.UID = "other-object" }, codes.Aborted},
		{"terminating", func(v *storage.Volume) { v.DeletionTimestamp = new(metav1.Now()) }, codes.AlreadyExists},
		{"lost ownership", func(v *storage.Volume) { v.Labels = nil }, codes.AlreadyExists},
		{"different class", func(v *storage.Volume) { v.Spec.VolumeClassRef.Name = "other" }, codes.AlreadyExists},
		{"resized", func(v *storage.Volume) { v.Spec.Size = resource.MustParse("100Gi") }, codes.AlreadyExists},
		{"changed pull secret", func(v *storage.Volume) { v.Spec.Source.Image.PullSecretRef.Name = "other" }, codes.AlreadyExists},
		{"foreign holder", func(v *storage.Volume) { v.Status.Holder = &storage.VolumeHolder{Name: "other", UID: "other-uid"} }, codes.FailedPrecondition},
		{"removed", nil, codes.Unavailable},
		{"status update", func(v *storage.Volume) { v.Status.Phase = storage.VolumePhaseProvisioning; v.ResourceVersion = "42" }, codes.OK},
	} {
		for _, role := range []string{"root", "bootstrap"} {
			t.Run(role+"/"+tc.name, func(t *testing.T) {
				c := testCentral()
				changeDiskAfterResponse(t, c, "create", role, tc.change)
				d := driver.WithClients(c, availableNetwork, registry{})
				req := request()
				_, err := d.CreateMachine(t.Context(), req)
				if tc.code == codes.OK {
					if err != nil {
						t.Fatal(err)
					}
					return
				}
				wantCode(t, err, tc.code)
				checkDiskOnlyAttempt(t, d, c, req)
			})
		}
	}
}

func TestCreateRejectsDiskReplacementOnRetry(t *testing.T) {
	for _, role := range []string{"root", "bootstrap"} {
		t.Run(role, func(t *testing.T) {
			c := testCentral()
			failOnce := true
			c.PrependReactor("create", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
				if failOnce {
					failOnce = false
					return true, nil, apierrors.NewServiceUnavailable("test failure")
				}
				return false, nil, nil
			})
			d := driver.WithClients(c, availableNetwork, registry{})
			req := request()
			_, err := d.CreateMachine(t.Context(), req)
			wantCode(t, err, codes.Unavailable)
			changeDiskAfterResponse(t, c, "get", role, func(v *storage.Volume) { v.UID = "successor" })
			_, err = d.CreateMachine(t.Context(), req)
			wantCode(t, err, codes.Aborted)
			checkDiskOnlyAttempt(t, d, c, req)
		})
	}
}

func TestCreateRetryRequiresTheSameCentralHolder(t *testing.T) {
	ctx := t.Context()
	c := testCentral()
	d := driver.WithClients(c, availableNetwork, registry{})
	req := request()
	created, err := d.CreateMachine(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	machines := c.ComputeV1alpha1().Machines("tenant")
	vm, err := machines.Get(ctx, req.Machine.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vm.UID = "current"
	if _, err := machines.Update(ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	volumes := c.StorageV1alpha1().Volumes("tenant")
	root, err := volumes.Get(ctx, vm.Spec.Volumes[0].VolumeRef.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	root.Status.Holder = &storage.VolumeHolder{Name: vm.Name, UID: vm.UID}
	if _, err := volumes.UpdateStatus(ctx, root, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	again, err := d.CreateMachine(ctx, req)
	if err != nil || again.ProviderID != created.ProviderID {
		t.Fatalf("same holder blocked a retry: %v", err)
	}
	root.Status.Holder.UID = "someone-else"
	if _, err := volumes.UpdateStatus(ctx, root, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_, err = d.CreateMachine(ctx, req)
	wantCode(t, err, codes.FailedPrecondition)
}

func TestCreateRetryDoesNotReplaceDisksOfAnExistingVM(t *testing.T) {
	for _, role := range []string{"root", "bootstrap"} {
		t.Run(role, func(t *testing.T) {
			ctx := t.Context()
			c := testCentral()
			store := registry{}
			d := driver.WithClients(c, availableNetwork, store)
			req := request()
			if _, err := d.CreateMachine(ctx, req); err != nil {
				t.Fatal(err)
			}
			volumes := c.StorageV1alpha1().Volumes("tenant")
			owner := provider.Identity{Name: req.Machine.Name, UID: string(req.Machine.UID), ClusterID: "shoot-uid"}
			name := owner.VolumeName(role)
			if err := volumes.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			// A previous VM exists even if MCM lost its create response.
			delete(store, owner.UID)
			_, err := d.CreateMachine(ctx, req)
			wantCode(t, err, codes.FailedPrecondition)
			if _, err := volumes.Get(ctx, name, metav1.GetOptions{}); !apierrors.IsNotFound(err) || len(store) != 0 {
				t.Fatal("retry replaced a missing VM disk or published fresh credentials")
			}
		})
	}
}

func TestCreateRetryDoesNotResurrectVanishedVM(t *testing.T) {
	c := testCentral()
	ctx := t.Context()
	d := driver.WithClients(c, availableNetwork, registry{})
	req := request()
	if _, err := d.CreateMachine(ctx, req); err != nil {
		t.Fatal(err)
	}
	vanished := false
	c.PrependReactor("get", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		if vanished {
			return false, nil, nil
		}
		handled, obj, err := ktesting.ObjectReaction(c.Tracker())(a)
		if err != nil {
			t.Fatal(err)
		}
		if err := c.Tracker().Delete(a.GetResource(), a.GetNamespace(), req.Machine.Name); err != nil {
			t.Fatal(err)
		}
		vanished = true
		return handled, obj, nil
	})
	_, err := d.CreateMachine(ctx, req)
	wantCode(t, err, codes.Aborted)
	checkDiskOnlyAttempt(t, d, c, req)
}
