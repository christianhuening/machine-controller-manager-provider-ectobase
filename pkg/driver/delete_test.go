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

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/driver"
)

// MCM records a failed operation on any retryable error. A normal delay in
// Central's finalizers must complete within one call during hibernation.
func TestDeleteWaitsForFinalizersWithoutReportingFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, store, d, del := provision(t)
		var pending atomic.Bool
		deletes := 0
		// Central accepts a DELETE and keeps serving the object while releasing
		// the grant. Model this for the Machine and both Volumes.
		c.PrependReactor("delete", "*", func(a ktesting.Action) (bool, runtime.Object, error) {
			if pending.Load() {
				t.Fatal("overlapping or repeated deletion")
			}
			name := a.(ktesting.DeleteAction).GetName()
			gvr, ns := a.GetResource(), a.GetNamespace()
			obj, err := c.Tracker().Get(gvr, ns, name)
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := obj.(*compute.Machine); ok && len(store) == 0 {
				t.Fatal("removed bootstrap before releasing Machine")
			}
			now := metav1.Now()
			obj.(metav1.Object).SetDeletionTimestamp(&now)
			if err := c.Tracker().Update(gvr, obj, ns); err != nil {
				t.Fatal(err)
			}
			pending.Store(true)
			deletes++
			time.AfterFunc(3*time.Second, func() {
				pending.Store(false)
				if err := c.Tracker().Delete(gvr, ns, name); err != nil {
					t.Error(err)
				}
			})
			return true, nil, nil
		})
		if _, err := d.DeleteMachine(t.Context(), del); err != nil {
			t.Fatal(err)
		}
		if pending.Load() || deletes != 3 || len(store) != 0 {
			t.Fatal("returned before all releases completed")
		}
	})
}

func provision(t *testing.T) (*fake.Clientset, registry, *driver.Driver, *mcm.DeleteMachineRequest) {
	t.Helper()
	c := fake.NewSimpleClientset()
	store := registry{}
	d := driver.WithClients(c, availableNetwork, store)
	req := request()
	created, err := d.CreateMachine(t.Context(), req)
	if err != nil {
		t.Fatal(err)
	}
	req.Machine.Spec.ProviderID = created.ProviderID
	return c, store, d, &mcm.DeleteMachineRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret}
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
		c, store, d, del := provision(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		calls := 0
		c.PrependReactor("delete", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
			calls++
			time.AfterFunc(250*time.Millisecond, cancel)
			return true, nil, nil
		})
		start := time.Now()
		_, err := d.DeleteMachine(ctx, del)
		wantCode(t, err, codes.Unavailable)
		if time.Since(start) != 250*time.Millisecond || calls != 1 || len(store) != 1 {
			t.Fatal("cancellation did not stop the wait immediately after the accepted delete")
		}
	})
}

func TestReleaseRechecksMachineIdentity(t *testing.T) {
	c, store, d, del := provision(t)
	machines := c.ComputeV1alpha1().Machines("tenant")
	vm, err := machines.Get(t.Context(), del.Machine.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vm.UID = "old-uid"
	if _, err := machines.Update(t.Context(), vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	c.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		// The original vanishes but the same name and labels are already present.
		vm.UID = "different-uid"
		return true, nil, c.Tracker().Update(a.GetResource(), vm, a.GetNamespace())
	})
	_, err = d.DeleteMachine(t.Context(), del)
	wantCode(t, err, codes.Aborted)
	if len(store) != 1 {
		t.Fatal("removed bootstrap during ownership change")
	}
}

func TestReleaseWaitsForDetachedDisksWithFreshPreconditions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, d, del := provision(t)
		volumes := c.StorageV1alpha1().Volumes("tenant")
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
		c.PrependReactor("delete", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
			pre := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
			if pre == nil || pre.ResourceVersion == nil || *pre.ResourceVersion != "released" {
				t.Fatal("deleted with stale holder information")
			}
			return false, nil, nil
		})
		if _, err := d.DeleteMachine(t.Context(), del); err != nil {
			t.Fatal(err)
		}
	})
}

func TestReleaseRetriesStaleVersionForSameUIDOnly(t *testing.T) {
	for _, scenario := range []string{"status update", "replacement", "owner changed", "same version"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c, store, d, del := provision(t)
				machines := c.ComputeV1alpha1().Machines("tenant")
				vm, err := machines.Get(t.Context(), del.Machine.Name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				vm.UID = "old-uid"
				vm.ResourceVersion = "1"
				if _, err := machines.Update(t.Context(), vm, metav1.UpdateOptions{}); err != nil {
					t.Fatal(err)
				}
				attempts := 0
				c.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
					attempts++
					pre := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
					if pre == nil || pre.UID == nil || *pre.UID != "old-uid" || pre.ResourceVersion == nil || *pre.ResourceVersion != vm.ResourceVersion {
						t.Fatal("missing or stale deletion preconditions")
					}
					if attempts > 1 {
						return false, nil, nil
					}
					vm.ResourceVersion = "2"
					switch scenario {
					case "replacement":
						vm.UID = "successor"
					case "owner changed":
						vm.Labels = nil
					case "same version":
						vm.ResourceVersion = "1"
					}
					if err := c.Tracker().Update(a.GetResource(), vm, a.GetNamespace()); err != nil {
						t.Fatal(err)
					}
					return true, nil, apierrors.NewConflict(a.GetResource().GroupResource(), vm.Name, errors.New("changed status"))
				})
				_, err = d.DeleteMachine(t.Context(), del)
				if scenario != "status update" {
					wantCode(t, err, codes.Aborted)
					if attempts != 1 || len(store) != 1 {
						t.Fatal("retried deletion without a safe version change")
					}
				} else if err != nil || attempts != 2 || len(store) != 0 {
					t.Fatalf("did not finish after concurrent status change: %v", err)
				}
			})
		})
	}
}

func TestReleaseUsesASharedDeadline(t *testing.T) {
	c, _, d, del := provision(t)
	// Spend part of the budget waiting for the Machine. A blocked Volume
	// must not start a second full wait.
	c.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		time.AfterFunc(75*time.Second, func() {
			if err := c.Tracker().Delete(a.GetResource(), a.GetNamespace(), del.Machine.Name); err != nil {
				t.Error(err)
			}
		})
		return true, nil, nil
	})
	c.PrependReactor("delete", "volumes", func(ktesting.Action) (bool, runtime.Object, error) { return true, nil, nil })
	expectReleaseTimeout(t, d, del)
}
