// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
	"context"
	"errors"
	"net/http"
	"strings"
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
	"k8s.io/apimachinery/pkg/types"
	ktesting "k8s.io/client-go/testing"

	"github.com/ectobase/machine-controller-manager-provider-ectobase/internal/bootstrap"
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
	_, err := f.release(ctx)
	return err
}

func (f *releaseFixture) release(ctx context.Context) (*mcm.DeleteMachineResponse, error) {
	return f.driver.DeleteMachine(ctx, f.request)
}

func (f *releaseFixture) replay(t *testing.T, response *mcm.DeleteMachineResponse) {
	t.Helper()
	if response == nil || response.LastKnownState == "" {
		t.Fatal("missing deletion observations for retry")
	}
	f.request.Machine.Status.LastKnownState = response.LastKnownState
	f.driver = driver.WithClients(f.client, availableNetwork, f.store)
}

type unavailableRegistry struct{ registry }

func (unavailableRegistry) Delete(context.Context, provider.Identity, string) error {
	return errors.New("registry unavailable")
}

func (f *releaseFixture) failAtRegistry(t *testing.T) *mcm.DeleteMachineResponse {
	t.Helper()
	f.driver = driver.WithClients(f.client, availableNetwork, unavailableRegistry{f.store})
	response, err := f.release(t.Context())
	wantCode(t, err, codes.Unavailable)
	if response == nil || response.LastKnownState == "" {
		t.Fatal("deletion error did not return the captured identities")
	}
	return response
}

func (f *releaseFixture) stopBeforeMachineDelete(t *testing.T) *mcm.DeleteMachineResponse {
	t.Helper()
	blocked := false
	f.client.PrependReactor("delete", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
		if blocked {
			return false, nil, nil
		}
		blocked = true
		return true, nil, apierrors.NewServiceUnavailable("test snapshot")
	})
	response, err := f.release(t.Context())
	wantCode(t, err, codes.Unavailable)
	if !blocked || response == nil || response.LastKnownState == "" {
		t.Fatal("deletion did not capture identities before the blocked write")
	}
	return response
}

func centralWrites(c *fake.Clientset) int {
	writes := 0
	for _, action := range c.Actions() {
		switch action.GetVerb() {
		case "create", "delete", "patch", "update":
			writes++
		}
	}
	return writes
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
		// The original vanishes but the same name and labels are already present.
		f.vm.UID = "different-uid"
		return true, nil, f.client.Tracker().Update(a.GetResource(), f.vm, a.GetNamespace())
	})
	response, err := f.release(t.Context())
	wantCode(t, err, codes.Aborted)
	if response == nil || response.LastKnownState == "" {
		t.Fatal("deletion error did not preserve the observed identities")
	}

	// MCM persists the response in the seed Machine and may call a fresh
	// provider process. The replacement must stop that retry before DELETE.
	f.replay(t, response)
	_, err = f.release(t.Context())
	wantCode(t, err, codes.Aborted)
	if deletes != 1 || len(f.store) != 1 {
		t.Fatal("the retry deleted a replacement or its bootstrap manifest")
	}
}

func TestDeleteRetryCompletesFromPersistedIdentities(t *testing.T) {
	f := provision(t)
	response := f.failAtRegistry(t)
	if !strings.Contains(response.LastKnownState, `"machine":{"absent":true}`) {
		t.Fatal("state did not record progress after Central removed the Machine")
	}

	// MCM persists the response before retrying. A new provider process must
	// accept the same disks and the confirmed absence of the original Machine.
	f.replay(t, response)
	final, err := f.release(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if final == nil || final.LastKnownState == "" || len(f.store) != 0 {
		t.Fatal("retry did not complete from the persisted deletion state")
	}
	machines, err := f.client.ComputeV1alpha1().Machines("tenant").List(t.Context(), metav1.ListOptions{})
	if err != nil || len(machines.Items) != 0 {
		t.Fatalf("Machine remained after retry: %v", err)
	}
	volumes, err := f.client.StorageV1alpha1().Volumes("tenant").List(t.Context(), metav1.ListOptions{})
	if err != nil || len(volumes.Items) != 0 {
		t.Fatalf("Volumes remained after retry: %v", err)
	}
}

func TestDeleteRetryKeepsIdentitiesFromPartialRead(t *testing.T) {
	for _, replace := range []bool{false, true} {
		name := "same root"
		if replace {
			name = "new root with the same labels"
		}
		t.Run(name, func(t *testing.T) {
			f := provision(t)
			failed := false
			f.client.PrependReactor("get", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
				if !failed && a.(ktesting.GetAction).GetName() == f.bootstrap.VolumeRef.Name {
					failed = true
					return true, nil, apierrors.NewServiceUnavailable("read interrupted")
				}
				return false, nil, nil
			})
			before := centralWrites(f.client)
			response, err := f.release(t.Context())
			wantCode(t, err, codes.Unavailable)
			if centralWrites(f.client) != before || len(f.store) != 1 {
				t.Fatal("incomplete observations allowed a write")
			}
			f.replay(t, response)
			if !replace {
				if err := f.remove(t.Context()); err != nil || len(f.store) != 0 {
					t.Fatalf("retry could not finish reading the original objects: %v", err)
				}
				return
			}

			volumes := f.client.StorageV1alpha1().Volumes("tenant")
			root, err := volumes.Get(t.Context(), f.root.VolumeRef.Name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			root.UID = "replacement"
			if _, err := volumes.Update(t.Context(), root, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			before = centralWrites(f.client)
			wantCode(t, f.remove(t.Context()), codes.Aborted)
			if centralWrites(f.client) != before || len(f.store) != 1 {
				t.Fatal("retry deleted resources after the first read lost the root UID")
			}
		})
	}
}

func TestDeleteRetryAcceptsVolumeDisappearance(t *testing.T) {
	f := provision(t)
	response := f.stopBeforeMachineDelete(t)
	root := f.root.VolumeRef.Name
	if err := f.client.StorageV1alpha1().Volumes("tenant").Delete(t.Context(), root, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	f.replay(t, response)
	final, err := f.release(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if final == nil || final.LastKnownState == response.LastKnownState {
		t.Fatal("retry did not record the Volume's confirmed disappearance")
	}
	if len(f.store) != 0 {
		t.Fatal("retry did not complete registry cleanup")
	}
}

func TestDeleteRetryAcceptsRestoredSeedAndRotatedCredentials(t *testing.T) {
	f := provision(t)
	response := f.stopBeforeMachineDelete(t)
	f.request.Machine.UID = "restored-seed-uid"
	f.request.Secret = f.request.Secret.DeepCopy()
	f.request.Secret.Data["token"] = []byte("rotated-central-token")
	f.request.Secret.Data["bootstrapPassword"] = []byte("rotated-registry-password")
	f.replay(t, response)

	final, err := f.release(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if final == nil || final.LastKnownState == "" || len(f.store) != 0 {
		t.Fatal("retry did not retain the provider identity across seed restore and credential rotation")
	}
}

func TestDeleteRetryPreservesUnrelatedReplacementMachine(t *testing.T) {
	f := provision(t)
	machines := f.client.ComputeV1alpha1().Machines("tenant")
	replacement := f.vm.DeepCopy()
	if err := machines.Delete(t.Context(), replacement.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	response := f.failAtRegistry(t)
	replacement.UID = "unrelated-replacement"
	replacement.ResourceVersion = ""
	replacement.Labels = nil
	replacement.Spec.Volumes = nil
	if _, err := machines.Create(t.Context(), replacement, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.replay(t, response)
	if _, err := f.release(t.Context()); err != nil {
		t.Fatal(err)
	}
	live, err := machines.Get(t.Context(), replacement.Name, metav1.GetOptions{})
	if err != nil || live.UID != replacement.UID {
		t.Fatal("deleted an unrelated replacement Machine")
	}
}

func TestDeleteRetryRejectsUnrelatedReplacementForRecordedUID(t *testing.T) {
	f := provision(t)
	response := f.stopBeforeMachineDelete(t)
	machines := f.client.ComputeV1alpha1().Machines("tenant")
	replacement := f.vm.DeepCopy()
	if err := machines.Delete(t.Context(), replacement.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	replacement.UID = "unrelated-replacement"
	replacement.ResourceVersion = ""
	replacement.Labels = nil
	replacement.Spec.Volumes = nil
	if _, err := machines.Create(t.Context(), replacement, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}

	f.replay(t, response)
	before := centralWrites(f.client)
	retry, err := f.release(t.Context())
	wantCode(t, err, codes.Aborted)
	if retry == nil || retry.LastKnownState != response.LastKnownState {
		t.Fatal("retry did not preserve the persisted state")
	}
	if centralWrites(f.client) != before || len(f.store) != 1 {
		t.Fatal("retry wrote after a same-name Machine replaced the recorded UID")
	}
	live, getErr := machines.Get(t.Context(), replacement.Name, metav1.GetOptions{})
	if getErr != nil || live.UID != replacement.UID {
		t.Fatal("retry removed the unrelated replacement Machine")
	}
}

func TestDeleteRetryRejectsReplacedVolume(t *testing.T) {
	for _, role := range []string{"root", "bootstrap"} {
		t.Run(role, func(t *testing.T) {
			f := provision(t)
			response := f.failAtRegistry(t)
			name := f.root.VolumeRef.Name
			if role == "bootstrap" {
				name = f.bootstrap.VolumeRef.Name
			}
			volumes := f.client.StorageV1alpha1().Volumes("tenant")
			volume, err := volumes.Get(t.Context(), name, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			if err := volumes.Delete(t.Context(), name, metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
			volume.UID = types.UID("replacement-" + role)
			volume.ResourceVersion = ""
			if _, err := volumes.Create(t.Context(), volume, metav1.CreateOptions{}); err != nil {
				t.Fatal(err)
			}

			f.replay(t, response)
			before := centralWrites(f.client)
			retry, err := f.release(t.Context())
			wantCode(t, err, codes.Aborted)
			if retry == nil || retry.LastKnownState != response.LastKnownState {
				t.Fatal("retry did not preserve the persisted state")
			}
			if centralWrites(f.client) != before || len(f.store) != 1 {
				t.Fatal("retry wrote after observing a replaced Volume")
			}
			live, getErr := volumes.Get(t.Context(), name, metav1.GetOptions{})
			if getErr != nil || live.UID != volume.UID {
				t.Fatal("retry removed the replacement Volume")
			}
		})
	}
}

func TestDeleteRetryRejectsRecreatedAbsentResource(t *testing.T) {
	for _, role := range []string{"machine", "root", "bootstrap"} {
		t.Run(role, func(t *testing.T) {
			f := provision(t)
			var recreate func()
			switch role {
			case "machine":
				machines := f.client.ComputeV1alpha1().Machines("tenant")
				original := f.vm.DeepCopy()
				if err := machines.Delete(t.Context(), original.Name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				recreate = func() {
					original.UID = "recreated-machine"
					original.ResourceVersion = ""
					if _, err := machines.Create(t.Context(), original, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
			default:
				volumes := f.client.StorageV1alpha1().Volumes("tenant")
				name := f.root.VolumeRef.Name
				if role == "bootstrap" {
					name = f.bootstrap.VolumeRef.Name
				}
				original, err := volumes.Get(t.Context(), name, metav1.GetOptions{})
				if err != nil {
					t.Fatal(err)
				}
				if err := volumes.Delete(t.Context(), name, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
				recreate = func() {
					original.UID = types.UID("recreated-" + role)
					original.ResourceVersion = ""
					if _, err := volumes.Create(t.Context(), original, metav1.CreateOptions{}); err != nil {
						t.Fatal(err)
					}
				}
			}

			response := f.failAtRegistry(t)
			recreate()
			f.replay(t, response)
			before := centralWrites(f.client)
			retry, err := f.release(t.Context())
			wantCode(t, err, codes.Aborted)
			if retry == nil || retry.LastKnownState != response.LastKnownState {
				t.Fatal("retry did not preserve the persisted state")
			}
			if centralWrites(f.client) != before || len(f.store) != 1 {
				t.Fatal("retry wrote after an absent resource reappeared")
			}
		})
	}
}

func TestDeleteRetryDoesNotAdoptInitiallyForeignObjects(t *testing.T) {
	for _, role := range []string{"machine", "root", "bootstrap"} {
		t.Run(role, func(t *testing.T) {
			f := provision(t)
			resource, name := "machines", f.vm.Name
			switch role {
			case "root":
				resource, name = "volumes", f.root.VolumeRef.Name
			case "bootstrap":
				resource, name = "volumes", f.bootstrap.VolumeRef.Name
			}
			// First see a foreign object. On the next call an object with the
			// same name and matching ownership labels occupies that slot.
			first := true
			f.client.PrependReactor("get", resource, func(a ktesting.Action) (bool, runtime.Object, error) {
				if !first || a.(ktesting.GetAction).GetName() != name {
					return false, nil, nil
				}
				first = false
				obj, err := f.client.Tracker().Get(a.GetResource(), a.GetNamespace(), name)
				if err != nil {
					t.Fatal(err)
				}
				obj.(metav1.Object).SetLabels(nil)
				obj.(metav1.Object).SetUID("foreign")
				return true, obj, nil
			})
			before := centralWrites(f.client)
			response, err := f.release(t.Context())
			wantCode(t, err, codes.FailedPrecondition)
			f.replay(t, response)
			wantCode(t, f.remove(t.Context()), codes.Aborted)
			if centralWrites(f.client) != before || len(f.store) != 1 {
				t.Fatal("retry adopted a resource that initially belonged to another owner")
			}
		})
	}
}

func TestDeletionStateFailsClosedWithoutWrites(t *testing.T) {
	tests := []struct {
		name  string
		state string
		code  codes.Code
	}{
		{"malformed", "ectobase.dev/delete/v1:{", codes.InvalidArgument},
		{"missing resource", `ectobase.dev/delete/v1:{"owner":"x","machine":{"unread":true},"root":{"uid":"root"}}`, codes.InvalidArgument},
		{"no observations", `ectobase.dev/delete/v1:{"owner":"x","machine":{"unread":true},"root":{"unread":true},"bootstrap":{"unread":true}}`, codes.InvalidArgument},
		{"conflicting observations", `ectobase.dev/delete/v1:{"owner":"x","machine":{"unread":true},"root":{"uid":"root","unread":true},"bootstrap":{"absent":true}}`, codes.InvalidArgument},
		{"unknown field", `ectobase.dev/delete/v1:{"owner":"x","machine":{"absent":true},"root":{"absent":true},"bootstrap":{"absent":true},"unexpected":true}`, codes.InvalidArgument},
		{"unsupported version", "ectobase.dev/delete/v2:{}", codes.FailedPrecondition},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := provision(t)
			f.request.Machine.Status.LastKnownState = tc.state
			before := centralWrites(f.client)
			response, err := f.release(t.Context())
			wantCode(t, err, tc.code)
			if response == nil || response.LastKnownState != tc.state {
				t.Fatal("validation error did not preserve the incoming state")
			}
			if centralWrites(f.client) != before || len(f.store) != 1 {
				t.Fatal("invalid state allowed a destructive write")
			}
		})
	}

	t.Run("different owner", func(t *testing.T) {
		f := provision(t)
		state := f.stopBeforeMachineDelete(t).LastKnownState
		f.request.Machine.Status.LastKnownState = state
		f.request.Machine.Spec.ProviderID = provider.ID("tenant", f.request.Machine.Name, "different-uid")
		f.driver = driver.WithClients(f.client, availableNetwork, f.store)
		before := centralWrites(f.client)
		response, err := f.release(t.Context())
		wantCode(t, err, codes.FailedPrecondition)
		if response == nil || response.LastKnownState != state {
			t.Fatal("owner mismatch did not preserve the incoming state")
		}
		if centralWrites(f.client) != before || len(f.store) != 1 {
			t.Fatal("owner mismatch allowed a destructive write")
		}
	})
}

func TestDeletionStateReplacesLegacyStateWithoutSecrets(t *testing.T) {
	f := provision(t)
	f.request.Machine.Status.LastKnownState = "another-provider/legacy-state"
	response := f.stopBeforeMachineDelete(t)
	state := response.LastKnownState
	if state == f.request.Machine.Status.LastKnownState || !strings.HasPrefix(state, "ectobase.dev/delete/v1:") {
		t.Fatal("legacy state was not replaced by a versioned Ectobase snapshot")
	}
	for _, secret := range []string{
		"sensitive", "registry.example.org", "shoot/config", "images/linux",
		"bootstrap-reader", "writer", "password", "#cloud-config", "tenant",
		"worker-1", "original-uid", "shoot-uid",
	} {
		if strings.Contains(state, secret) {
			t.Fatalf("deletion state exposed %q", secret)
		}
	}
	if len(state) > 1024 {
		t.Fatalf("deletion state is unexpectedly large: %d bytes", len(state))
	}
}

func TestDeletePreservesIncomingStateOnEarlyError(t *testing.T) {
	req := request()
	req.Machine.Status.LastKnownState = "another-provider/legacy-state"
	response, err := driver.WithClients(nil, nil, nil).DeleteMachine(t.Context(), &mcm.DeleteMachineRequest{
		Machine: req.Machine, MachineClass: nil, Secret: req.Secret,
	})
	wantCode(t, err, codes.InvalidArgument)
	if response == nil || response.LastKnownState != req.Machine.Status.LastKnownState {
		t.Fatal("early error discarded the incoming state")
	}
}

func TestReleaseSkipsDeleteAfterRevalidationConfirmsAbsence(t *testing.T) {
	f := provision(t)
	gets := 0
	f.client.PrependReactor("get", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		gets++
		if gets != 3 {
			return false, nil, nil
		}
		get := a.(ktesting.GetAction)
		if err := f.client.Tracker().Delete(a.GetResource(), a.GetNamespace(), get.GetName()); err != nil {
			t.Fatal(err)
		}
		return true, nil, apierrors.NewNotFound(a.GetResource().GroupResource(), get.GetName())
	})
	if err := f.remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	machineDeletes := 0
	for _, action := range f.client.Actions() {
		if action.GetVerb() == "delete" && action.GetResource().Resource == "machines" {
			machineDeletes++
		}
	}
	if gets < 4 || machineDeletes != 0 {
		t.Fatalf("sent %d stale Machine DELETEs after revalidation confirmed absence", machineDeletes)
	}
}

func TestReleaseWaitsWhenRevalidationFindsANewHolder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := provision(t)
		name := f.root.VolumeRef.Name
		rootReads := 0
		f.client.PrependReactor("get", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.(ktesting.GetAction).GetName() != name {
				return false, nil, nil
			}
			_, err := f.client.Tracker().Get(a.GetResource(), a.GetNamespace(), f.bootstrap.VolumeRef.Name)
			if !apierrors.IsNotFound(err) {
				return false, nil, nil
			}
			rootReads++
			if rootReads != 2 {
				return false, nil, nil
			}
			// A holder appears between the initial GET and final validation.
			obj, err := f.client.Tracker().Get(a.GetResource(), a.GetNamespace(), name)
			if err != nil {
				t.Fatal(err)
			}
			v := obj.(*storage.Volume)
			v.Status.Holder = &storage.VolumeHolder{Name: "new-user", UID: "other"}
			v.ResourceVersion = "held"
			return true, v, nil
		})
		f.client.PrependReactor("delete", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
			if a.(ktesting.DeleteAction).GetName() == name && rootReads <= 2 {
				t.Fatal("sent a DELETE after seeing a new holder")
			}
			return false, nil, nil
		})
		if err := f.remove(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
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
	check := func(name string, setup func(*testing.T, *releaseFixture, func() error)) {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := provision(t)

				create := func() error {
					replacement := f.vm.DeepCopy()
					replacement.UID = "successor"
					replacement.Labels = nil
					replacement.Spec.Volumes = []compute.MachineVolume{f.root}
					return f.client.Tracker().Create(compute.SchemeGroupVersion.WithResource("machines"), replacement, replacement.Namespace)
				}
				setup(t, f, create)
				err := f.remove(t.Context())
				volumes := f.client.StorageV1alpha1().Volumes("tenant")
				if _, getErr := volumes.Get(t.Context(), f.root.VolumeRef.Name, metav1.GetOptions{}); getErr != nil {
					t.Fatal("deleted the replacement's root before Central marked it held")
				}
				wantCode(t, err, codes.FailedPrecondition)
			})
		})
	}

	check("while waiting for bootstrap finalizers", func(t *testing.T, f *releaseFixture, create func() error) {
		f.duringRelease(t, f.bootstrap.VolumeRef.Name, create)
	})

	check("during final disk reads", func(t *testing.T, f *releaseFixture, create func() error) {
		// Once the bootstrap disk is gone, a new Machine references
		// the root while the driver rechecks the other disk.
		checkingRoot := false
		f.client.PrependReactor("get", "volumes", func(a ktesting.Action) (bool, runtime.Object, error) {
			name := a.(ktesting.GetAction).GetName()
			if name == f.root.VolumeRef.Name {
				_, err := f.client.Tracker().Get(a.GetResource(), a.GetNamespace(), f.bootstrap.VolumeRef.Name)
				checkingRoot = apierrors.IsNotFound(err)
			} else if checkingRoot && name == f.bootstrap.VolumeRef.Name {
				if err := create(); err != nil {
					t.Fatal(err)
				}
				checkingRoot = false
			}
			return false, nil, nil
		})
	})

	check("after a stale root DELETE", func(t *testing.T, f *releaseFixture, create func() error) {
		volumes := f.client.StorageV1alpha1().Volumes("tenant")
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
	})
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

func TestReleaseRejectsVolumeRecreatedDuringManifestCleanup(t *testing.T) {
	for _, tc := range []struct {
		role   string
		absent bool
	}{{"bootstrap", false}, {"root", false}, {"bootstrap", true}, {"root", true}} {
		name := tc.role
		if tc.absent {
			name += " initially absent"
		}
		t.Run(name, func(t *testing.T) {
			f := provision(t)
			ctx := t.Context()
			volumes := f.client.StorageV1alpha1().Volumes("tenant")
			diskName := f.bootstrap.VolumeRef.Name
			if tc.role == "root" {
				diskName = f.root.VolumeRef.Name
			}
			disk, err := volumes.Get(ctx, diskName, metav1.GetOptions{})
			if err != nil {
				t.Fatal(err)
			}
			disk.UID = "original-disk"
			if _, err := volumes.Update(ctx, disk, metav1.UpdateOptions{}); err != nil {
				t.Fatal(err)
			}
			remove := func() {
				if err := volumes.Delete(ctx, diskName, metav1.DeleteOptions{}); err != nil {
					t.Fatal(err)
				}
			}
			if tc.absent {
				remove()
			}
			store := updatingRegistry{f.store, func() {
				if !tc.absent {
					remove()
				}
				disk.UID = "new-disk"
				if _, err := volumes.Create(ctx, disk, metav1.CreateOptions{}); err != nil {
					t.Fatal(err)
				}
			}}
			f.driver = driver.WithClients(f.client, availableNetwork, store)
			err = f.remove(ctx)
			if replacement, getErr := volumes.Get(ctx, diskName, metav1.GetOptions{}); getErr != nil || replacement.UID != "new-disk" {
				t.Fatal("destroyed a new disk with matching ownership labels")
			}
			wantCode(t, err, codes.Aborted)
		})
	}
}

func TestReleaseKeepsBootstrapSourceThroughMachineFinalization(t *testing.T) {
	f := provision(t)
	ctx := t.Context()
	server := privateRegistry(t)
	repo := strings.TrimPrefix(server.URL, "https://") + "/private/bootstrap"
	f.request.Secret.Data["bootstrapRepository"] = []byte(repo)
	store, err := bootstrap.NewStore(repo, "writer", "password", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	owner := provider.Identity{Name: f.vm.Name, UID: string(f.request.Machine.UID), ClusterID: "shoot-uid"}
	ref, err := store.Publish(ctx, owner, []byte("#cloud-config\n"))
	if err != nil {
		t.Fatal(err)
	}
	volumes := f.client.StorageV1alpha1().Volumes("tenant")
	v, err := volumes.Get(ctx, f.bootstrap.VolumeRef.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	v.Spec.Source.Image.Reference = ref
	if _, err := volumes.Update(ctx, v, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	_, digest, _ := strings.Cut(ref, "@")
	server.checkManifest(t, http.MethodDelete, "mcm-"+owner.UID, http.StatusAccepted)
	server.checkManifest(t, http.MethodGet, digest, http.StatusOK)

	f.client.PrependReactor("delete", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
		if err := f.client.Tracker().Delete(storage.SchemeGroupVersion.WithResource("volumes"), v.Namespace, v.Name); err != nil {
			t.Fatal(err)
		}
		return false, nil, nil
	})
	f.driver = driver.WithClients(f.client, availableNetwork, store)
	if _, err := f.release(ctx); err != nil {
		t.Fatal(err)
	}
	server.checkManifest(t, http.MethodGet, digest, http.StatusNotFound)
}
