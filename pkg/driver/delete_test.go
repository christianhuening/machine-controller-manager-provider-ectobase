// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned/fake"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"

	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/driver"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

// MCM records a failed operation on any retryable error. A normal delay in
// Central's finalizers must complete within one call during hibernation.
func TestDeleteWaitsForFinalizersWithoutReportingFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := provision(t)
		var pending atomic.Bool
		deletes := 0
		// Central accepts a DELETE and keeps serving the object while releasing
		// the grant. Model this for the Machine and both Volumes.
		f.client.PrependReactor("delete", "*", func(a ktesting.Action) (bool, runtime.Object, error) {
			if pending.Load() {
				t.Fatal("overlapping or repeated deletion")
			}
			name := a.(ktesting.DeleteAction).GetName()
			gvr, ns := a.GetResource(), a.GetNamespace()
			obj, err := f.client.Tracker().Get(gvr, ns, name)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := obj.(*compute.Machine); ok && len(f.store) == 0 {
				t.Fatal("removed bootstrap before releasing Machine")
			}
			now := metav1.Now()
			obj.(metav1.Object).SetDeletionTimestamp(&now)
			if err := f.client.Tracker().Update(gvr, obj, ns); err != nil {
				t.Fatal(err)
			}
			pending.Store(true)
			deletes++
			time.AfterFunc(3*time.Second, func() {
				pending.Store(false)
				if err := f.client.Tracker().Delete(gvr, ns, name); err != nil {
					t.Error(err)
				}
			})
			return true, nil, nil
		})
		if err := f.remove(t.Context()); err != nil {
			t.Fatal(err)
		}
		if pending.Load() || deletes != 3 || len(f.store) != 0 {
			t.Fatal("returned before all releases completed")
		}
	})
}

type releaseFixture struct {
	client          *fake.Clientset
	store           registry
	driver          *driver.Driver
	request         *mcm.DeleteMachineRequest
	vm              *compute.Machine
	root, bootstrap compute.MachineVolume
}

func provision(t *testing.T) *releaseFixture {
	t.Helper()
	c := testCentral()
	store := registry{}
	d := driver.WithClients(c, availableNetwork, store)
	req := request()
	created, err := d.CreateMachine(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.Machine.Spec.ProviderID = created.ProviderID
	machines := c.ComputeV1alpha1().Machines("tenant")
	vm, err := machines.Get(t.Context(), req.Machine.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vm.UID = "old-uid"
	vm.ResourceVersion = "1"
	if _, err := machines.Update(t.Context(), vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	return &releaseFixture{client: c, store: store, driver: d, vm: vm,
		root: vm.Spec.Volumes[0], bootstrap: vm.Spec.Volumes[1],
		request: &mcm.DeleteMachineRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret}}
}

func (f *releaseFixture) remove(ctx context.Context) error {
	_, err := f.driver.DeleteMachine(ctx, f.request)
	return err
}

func expectReleaseTimeout(t *testing.T, d *driver.Driver, del *mcm.DeleteMachineRequest) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		_, err := d.DeleteMachine(t.Context(), del)
		wantCode(t, err, codes.Unavailable)
		if elapsed := time.Since(start); elapsed != 2*time.Minute {
			t.Errorf("release timeout %s, expected two minutes", elapsed)
		}
	})
}

func TestCancelWhileCentralIsTerminating(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := provision(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		f.client.PrependReactor("delete", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
			calls++
			time.AfterFunc(250*time.Millisecond, cancel)
			return true, nil, nil
		})
		start := time.Now()
		err := f.remove(ctx)
		wantCode(t, err, codes.Unavailable)
		if time.Since(start) != 250*time.Millisecond || calls != 1 || len(f.store) != 1 {
			t.Fatal("cancellation did not stop the wait immediately after the accepted delete")
		}
	})
}

func TestReleaseRechecksMachineIdentity(t *testing.T) {
	f := provision(t)
	deletes := 0
	f.client.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		deletes++
		if deletes > 1 {
			return false, nil, nil
		}
		// The original vanishes but the same name and labels are already present.
		f.vm.UID = "different-uid"
		return true, nil, f.client.Tracker().Update(a.GetResource(), f.vm, a.GetNamespace())
	})
	wantCode(t, f.attempt(t.Context(), f.store), codes.Aborted)
	if len(f.store) != 1 {
		t.Fatal("removed bootstrap during ownership change")
	}
	f.noCleanup(t, codes.Aborted)
}

func TestReleaseWaitsForDetachedDisksWithFreshPreconditions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := provision(t)
		volumes := f.client.StorageV1alpha1().Volumes("tenant")
		list, err := volumes.List(t.Context(), metav1.ListOptions{})
		if err != nil || len(list.Items) != 2 {
			t.Fatalf("expected two volumes: %v", err)
		}
		for i := range list.Items {
			v := &list.Items[i]
			v.Status.Holder = &storage.VolumeHolder{Name: "worker-1", UID: "central-uid"}
			if _, err := volumes.UpdateStatus(t.Context(), v, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		time.AfterFunc(5*time.Second, func() {
			for i := range list.Items {
				v := &list.Items[i]
				v.Status.Holder = nil
				v.ResourceVersion = "released"
				if _, err := volumes.UpdateStatus(t.Context(), v, metav1.UpdateOptions{}); err != nil {
					t.Error(err)
				}
			}
		})
		f.client.PrependReactor("delete", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
			pre := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
			if pre == nil || pre.ResourceVersion == nil || *pre.ResourceVersion != "released" {
				t.Fatal("deleted with stale holder information")
			}
			return false, nil, nil
		})
		if err := f.remove(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}

func TestReleaseRetriesStaleVersionForSameUIDOnly(t *testing.T) {
	for _, tc := range []struct {
		name             string
		concurrentChange func(*compute.Machine)
		retry            bool
	}{
		{"status update", func(vm *compute.Machine) { vm.ResourceVersion = "2" }, true},
		{"replacement", func(vm *compute.Machine) { vm.UID = "successor"; vm.ResourceVersion = "2" }, false},
		{"owner changed", func(vm *compute.Machine) { vm.Labels = nil; vm.ResourceVersion = "2" }, false},
		{"same version", func(*compute.Machine) {}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := provision(t)
				attempts := 0
				f.client.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
					attempts++
					pre := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
					if pre == nil || pre.UID == nil || *pre.UID != "old-uid" || pre.ResourceVersion == nil || *pre.ResourceVersion != f.vm.ResourceVersion {
						t.Fatal("missing or stale deletion preconditions")
					}
					if attempts > 1 {
						return false, nil, nil
					}
					tc.concurrentChange(f.vm)
					if err := f.client.Tracker().Update(a.GetResource(), f.vm, a.GetNamespace()); err != nil {
						t.Fatal(err)
					}
					return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), f.vm.Name, errors.New("changed status"))
				})
				err := f.remove(t.Context())
				if !tc.retry {
					wantCode(t, err, codes.Aborted)
					if attempts != 1 || len(f.store) != 1 {
						t.Fatal("retried deletion without a safe version change")
					}
				} else if err != nil || attempts != 2 || len(f.store) != 0 {
					t.Fatalf("did not finish after concurrent status change: %v", err)
				}
			})
		})
	}
}

func TestReleaseUsesASharedDeadline(t *testing.T) {
	f := provision(t)
	// Spend part of the budget waiting for the Machine. A blocked Volume
	// must not start a second full wait.
	f.client.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		time.AfterFunc(75*time.Second, func() {
			if err := f.client.Tracker().Delete(a.GetResource(), a.GetNamespace(), f.request.Machine.Name); err != nil {
				t.Error(err)
			}
		})
		return true, nil, nil
	})
	f.client.PrependReactor("delete", "volumes", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, nil })
	expectReleaseTimeout(t, f.driver, f.request)
}

// Run a concurrent write while Central is still finalizing the selected disk.
func (f *releaseFixture) duringRelease(t *testing.T, name string, write func() error) {
	t.Helper()
	f.client.PrependReactor("delete", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
		if a.(ktesting.DeleteAction).GetName() != name {
			return false, nil, nil
		}
		time.AfterFunc(250*time.Millisecond, func() {
			if err := write(); err != nil {
				t.Error(err)
			}
			if err := f.client.Tracker().Delete(a.GetResource(), a.GetNamespace(), name); err != nil {
				t.Error(err)
			}
		})
		return true, nil, nil
	})
}

func TestReleaseProtectsDiskReferencedByLateReplacement(t *testing.T) {
	for _, tc := range []struct {
		when     string
		conflict bool
	}{{"while waiting for bootstrap finalizers", false}, {"after a stale root DELETE", true}} {
		t.Run(tc.when, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := provision(t)

				create := func() error {
					replacement := f.vm.DeepCopy()
					replacement.UID = "successor"
					replacement.Labels = nil
					replacement.Spec.Volumes = []compute.MachineVolume{f.root}
					return f.client.Tracker().Create(compute.SchemeGroupVersion.WithResource("machines"), replacement, replacement.Namespace)
				}
				volumes := f.client.StorageV1alpha1().Volumes("tenant")
				if tc.conflict {
					v, err := volumes.Get(t.Context(), f.root.VolumeRef.Name, metav1.GetOptions{})
					if err != nil {
						t.Fatal(err)
					}
					v.ResourceVersion = "1"
					if _, err := volumes.Update(t.Context(), v, metav1.UpdateOptions{}); err != nil {
						t.Fatal(err)
					}
					f.client.PrependReactor("delete", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
						if a.(ktesting.DeleteAction).GetName() != v.Name || v.ResourceVersion != "1" {
							return false, nil, nil
						}
						if err := create(); err != nil {
							t.Fatal(err)
						}
						v.ResourceVersion = "2"
						if err := f.client.Tracker().Update(a.GetResource(), v, v.Namespace); err != nil {
							t.Fatal(err)
						}
						return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), v.Name, errors.New("changed status"))
					})
				} else {
					f.duringRelease(t, f.bootstrap.VolumeRef.Name, create)
				}
				err := f.remove(t.Context())
				if _, getErr := volumes.Get(t.Context(), f.root.VolumeRef.Name, metav1.GetOptions{}); getErr != nil {
					t.Fatal("deleted the replacement's root before Central marked it held")
				}
				wantCode(t, err, codes.FailedPrecondition)
			})
		})
	}
}

func TestReleaseRequiresPreviouslyRemovedResourcesToStayGone(t *testing.T) {
	for _, tc := range []struct {
		what    string
		machine bool
	}{{"Machine", true}, {"bootstrap Volume", false}} {
		t.Run(tc.what, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := provision(t)

				volumes := f.client.StorageV1alpha1().Volumes("tenant")
				disk, err := volumes.Get(t.Context(), f.bootstrap.VolumeRef.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				f.duringRelease(t, f.root.VolumeRef.Name, func() error {
					if tc.machine {
						vm := f.vm.DeepCopy()
						vm.UID = "recreated"
						_, err := f.client.ComputeV1alpha1().Machines(vm.Namespace).Create(t.Context(), vm, metav1.CreateOptions{})
						return err
					}
					disk.UID = "recreated"
					_, err := volumes.Create(t.Context(), disk, metav1.CreateOptions{})
					return err
				})
				wantCode(t, f.remove(t.Context()), codes.Aborted)
			})
		})
	}
}

type updatingRegistry struct {
	registry
	afterDelete func()
}

func (s updatingRegistry) Delete(ctx context.Context, owner provider.Identity, source string) error {
	if err := s.registry.Delete(ctx, owner, source); err != nil {
		return err
	}
	s.afterDelete()
	return nil
}

type diskReplacement struct {
	role   string
	absent bool
}

var diskReplacements = []diskReplacement{
	{"bootstrap", false}, {"root", false}, {"bootstrap", true}, {"root", true},
}

func (tc diskReplacement) name() string {
	if tc.absent {
		return tc.role + " initially absent"
	}
	return tc.role
}

func (tc diskReplacement) prepare(t *testing.T, f *releaseFixture) (string, func()) {
	t.Helper()
	ctx := t.Context()
	volumes := f.client.StorageV1alpha1().Volumes("tenant")
	name := f.bootstrap.VolumeRef.Name
	if tc.role == "root" {
		name = f.root.VolumeRef.Name
	}
	disk, err := volumes.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	remove := func() {
		t.Helper()
		if err := volumes.Delete(ctx, name, metav1.DeleteOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	if tc.absent {
		remove()
	}
	return name, func() {
		t.Helper()
		if !tc.absent {
			remove()
		}
		disk.UID = "new-disk"
		if _, err := volumes.Create(ctx, disk, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}

func TestReleaseRejectsVolumeRecreatedDuringManifestCleanup(t *testing.T) {
	for _, tc := range diskReplacements {
		t.Run(tc.name(), func(t *testing.T) {
			f := provision(t)
			ctx := t.Context()
			volumes := f.client.StorageV1alpha1().Volumes("tenant")
			diskName, replace := tc.prepare(t, f)
			err := f.attempt(ctx, updatingRegistry{f.store, replace})
			if replacement, getErr := volumes.Get(ctx, diskName, metav1.GetOptions{}); getErr != nil || replacement.UID != "new-disk" {
				t.Fatal("destroyed a new disk with matching ownership labels")
			}
			if tc.absent && tc.role == "root" {
				if _, err := volumes.Get(ctx, f.bootstrap.VolumeRef.Name, metav1.GetOptions{}); err != nil {
					t.Fatal("removed bootstrap after an absent root reappeared")
				}
			}
			wantCode(t, err, codes.Aborted)
		})
	}
}
