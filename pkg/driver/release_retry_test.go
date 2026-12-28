// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
	"bytes"
	"context"
	"net/http"
	"strings"
	"testing"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"

	"github.com/ectobase/machine-controller-manager-provider-ectobase/internal/bootstrap"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/driver"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

// MCM can relay a failed deletion response to a different driver process.
func (f *releaseFixture) attempt(ctx context.Context, store driver.Bootstrap) error {
	r := *f.request
	r.Machine = r.Machine.DeepCopy()
	next := driver.WithClients(f.client, availableNetwork, store)
	reply, err := next.DeleteMachine(ctx, &r)
	f.request.Machine.Status.LastKnownState = ""
	if reply != nil {
		f.request.Machine.Status.LastKnownState = reply.LastKnownState
	}
	return err
}

func (f *releaseFixture) noCleanup(t *testing.T, want codes.Code) {
	t.Helper()
	f.client.ClearActions()
	before := len(f.store)
	err := f.attempt(t.Context(), updatingRegistry{f.store, func() {
		t.Error("attempted to delete the manifest")
	}})
	for _, a := range f.client.Actions() {
		if a.GetVerb() != "get" {
			t.Errorf("unexpected %s on %s", a.GetVerb(), a.GetResource().Resource)
		}
	}
	if len(f.store) != before {
		t.Fatal("removed bootstrap during ownership change")
	}
	wantCode(t, err, want)
}

func (f *releaseFixture) failMachineDelete(t *testing.T) {
	t.Helper()
	first := true
	f.client.PrependReactor("delete", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
		if first {
			first = false
			return true, nil, apierrors.NewServiceUnavailable("retry")
		}
		return false, nil, nil
	})
	wantCode(t, f.attempt(t.Context(), f.store), codes.Unavailable)
	if first {
		t.Fatal("expected a Machine DELETE")
	}
}

func TestReleaseKeepsDiskIdentitiesWhileMachineDeletionIsPending(t *testing.T) {
	for _, tc := range diskReplacements {
		t.Run(tc.name(), func(t *testing.T) {
			f := provision(t)
			_, replace := tc.prepare(t, f)
			f.failMachineDelete(t)
			replace()
			f.noCleanup(t, codes.Aborted)
			f.noCleanup(t, codes.Aborted)
		})
	}
}

func TestReleaseKeepsMachineAbsenceDuringRegistryOutage(t *testing.T) {
	f := provision(t)
	machines := f.client.ComputeV1alpha1().Machines("tenant")
	if err := machines.Delete(t.Context(), f.vm.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	wantCode(t, f.attempt(t.Context(), unavailableStore{f.store}), codes.Unavailable)
	f.vm.UID = "new-machine"
	if _, err := machines.Create(t.Context(), f.vm, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.noCleanup(t, codes.Aborted)
	f.noCleanup(t, codes.Aborted)
}

func TestReleaseRejectsUnreadableState(t *testing.T) {
	for _, raw := range []string{"sensitive", "null", "{}", `{"version":2}`, `{"Machine":"old-uid","unknown":"sensitive"}`} {
		t.Run(raw, func(t *testing.T) {
			f := provision(t)
			f.request.Machine.Status.LastKnownState = raw
			f.noCleanup(t, codes.FailedPrecondition)
			if strings.Contains(f.request.Machine.Status.LastKnownState, "sensitive") {
				t.Fatal("echoed invalid status into a response")
			}
			f.noCleanup(t, codes.FailedPrecondition)
		})
	}
}

func TestReleaseRejectsStateForAnotherOwner(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*mcm.DeleteMachineRequest)
	}{
		{"tenant", func(r *mcm.DeleteMachineRequest) {
			r.Secret.Data["namespace"] = []byte("another")
			r.Machine.Spec.ProviderID = provider.ID("another", r.Machine.Name, string(r.Machine.UID))
		}},
		{"provider ID", func(r *mcm.DeleteMachineRequest) {
			r.Machine.Spec.ProviderID = provider.ID("tenant", r.Machine.Name, "other-uid")
		}},
		{"Shoot", func(r *mcm.DeleteMachineRequest) {
			r.MachineClass.ProviderSpec.Raw = bytes.Replace(r.MachineClass.ProviderSpec.Raw, []byte("shoot-uid"), []byte("other-shoot"), 1)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := provision(t)
			f.failMachineDelete(t)
			state := f.request.Machine.Status.LastKnownState
			tc.change(f.request)
			f.noCleanup(t, codes.FailedPrecondition)
			if len(f.client.Actions()) > 0 || state == "" || f.request.Machine.Status.LastKnownState != state {
				t.Fatal("used the wrong scope or lost the original state")
			}
		})
	}
}

func TestReleaseKeepsTheUIDOfAnIncompatibleBootstrap(t *testing.T) {
	f := provision(t)
	secret := f.request.Secret
	wrong := secret.DeepCopy()
	wrong.Data["bootstrapRepository"] = []byte("registry.example.org/wrong/config")
	f.request.Secret = wrong
	f.noCleanup(t, codes.AlreadyExists)

	f.request.Secret = secret
	volumes := f.client.StorageV1alpha1().Volumes("tenant")
	v, err := volumes.Get(t.Context(), f.bootstrap.VolumeRef.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	v.UID = "different-disk"
	if _, err := volumes.Update(t.Context(), v, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.noCleanup(t, codes.Aborted)
}

func TestReleasePreservesOnlyObservedIdentities(t *testing.T) {
	f := provision(t)
	secret := f.request.Secret
	invalid := secret.DeepCopy()
	delete(invalid.Data, "bootstrapPassword")
	f.request.Secret = invalid
	f.noCleanup(t, codes.InvalidArgument)
	if f.request.Machine.Status.LastKnownState != "" {
		t.Fatal("recorded a release without observing any object")
	}
	f.request.Secret = secret
	f.failMachineDelete(t)
	state := f.request.Machine.Status.LastKnownState
	if state == "" {
		t.Fatal("missing identities after an interrupted release")
	}
	for _, key := range []string{"endpoint", "token", "userData", "bootstrapPassword", "bootstrapRepository", "bootstrapPullSecret", "bootstrapUsername"} {
		if strings.Contains(state, string(secret.Data[key])) {
			t.Fatalf("included %s in status", key)
		}
	}
	f.request.Secret = nil
	f.noCleanup(t, codes.InvalidArgument)
	f.request.Secret = invalid
	f.noCleanup(t, codes.InvalidArgument)
	if state != f.request.Machine.Status.LastKnownState {
		t.Fatal("lost release identities on invalid credentials")
	}

	// Restoring the seed changes its UID. The provider ID is stable.
	f.request.Machine.UID = "restored"
	f.request.Secret = secret.DeepCopy()
	f.request.Secret.Data["token"] = []byte("rotated")
	f.vm.ResourceVersion = "2"
	if _, err := f.client.ComputeV1alpha1().Machines("tenant").Update(t.Context(), f.vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	f.client.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		p := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
		if p == nil || p.UID == nil || *p.UID != f.vm.UID || p.ResourceVersion == nil || *p.ResourceVersion != "2" {
			t.Error("did not refresh the original Machine's delete preconditions")
		}
		return false, nil, nil
	})
	if err := f.attempt(t.Context(), f.store); err != nil {
		t.Fatal(err)
	}
	if len(f.store) != 0 || f.request.Machine.Status.LastKnownState != "" {
		t.Fatal("leftover manifest or release state")
	}
}

func TestReleaseChecksTheDisksAgainAfterMachineFinalization(t *testing.T) {
	f := provision(t)
	volumes := f.client.StorageV1alpha1().Volumes("tenant")
	v, err := volumes.Get(t.Context(), f.root.VolumeRef.Name, metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	f.client.PrependReactor("delete", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
		v.UID = "replacement"
		if err := f.client.Tracker().Update(storage.SchemeGroupVersion.WithResource("volumes"), v, v.Namespace); err != nil {
			t.Fatal(err)
		}
		return false, nil, nil
	})
	wantCode(t, f.attempt(t.Context(), f.store), codes.Aborted)
	if len(f.store) != 1 {
		t.Fatal("removed manifest after a disk was replaced")
	}
	f.noCleanup(t, codes.Aborted)
}

func TestReleaseDistinguishesOwnershipChangesFromUnrelatedReplacements(t *testing.T) {
	f := provision(t)
	f.failMachineDelete(t)
	machines := f.client.ComputeV1alpha1().Machines("tenant")
	update := func() {
		t.Helper()
		if _, err := machines.Update(t.Context(), f.vm, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	f.vm.Labels = nil
	f.vm.Spec.Volumes = nil
	update()
	f.noCleanup(t, codes.Aborted)

	// A foreign VM can reuse the name, but it must release both references
	// before we can clean up disks belonging to the original Machine.
	f.vm.UID = "new-vm"
	f.vm.Spec.Volumes = []compute.MachineVolume{f.root}
	update()
	f.noCleanup(t, codes.FailedPrecondition)
	f.vm.Spec.Volumes = nil
	update()
	if err := f.attempt(t.Context(), f.store); err != nil {
		t.Fatal(err)
	}
	if vm, err := machines.Get(t.Context(), f.vm.Name, metav1.GetOptions{}); err != nil || vm.UID != f.vm.UID || len(f.store) != 0 {
		t.Fatal("expected to release only the original resources")
	}
}

func TestReleaseRemembersThatTheFirstObjectWasForeign(t *testing.T) {
	for _, kind := range []string{"Machine", "root", "bootstrap"} {
		t.Run(kind, func(t *testing.T) {
			f := provision(t)
			resource := compute.SchemeGroupVersion.WithResource("machines")
			name := f.vm.Name
			if kind != "Machine" {
				resource = storage.SchemeGroupVersion.WithResource("volumes")
				name = f.root.VolumeRef.Name
				if kind == "bootstrap" {
					name = f.bootstrap.VolumeRef.Name
				}
			}
			obj, err := f.client.Tracker().Get(resource, f.vm.Namespace, name)
			if err != nil {
				t.Fatal(err)
			}
			meta := obj.(metav1.Object)
			labels := meta.GetLabels()
			meta.SetLabels(nil)
			put := func() {
				t.Helper()
				if err := f.client.Tracker().Update(resource, obj, f.vm.Namespace); err != nil {
					t.Fatal(err)
				}
			}
			put()
			f.noCleanup(t, codes.FailedPrecondition)
			meta.SetLabels(labels)
			meta.SetUID("replacement")
			put()
			f.noCleanup(t, codes.Aborted)
			f.noCleanup(t, codes.Aborted)
		})
	}
}

func TestReleaseUsesTheFirstBootstrapSourceIfTheDiskDisappears(t *testing.T) {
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
	manifest := func(method, name string, want int) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, server.URL+"/v2/private/bootstrap/manifests/"+name, nil)
		if err != nil {
			t.Fatal(err)
		}
		req.SetBasicAuth("writer", "password")
		res, err := server.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("%s manifest returned %d, want %d", method, res.StatusCode, want)
		}
	}
	_, digest, _ := strings.Cut(ref, "@")
	manifest(http.MethodDelete, "mcm-"+owner.UID, http.StatusAccepted)
	manifest(http.MethodGet, digest, http.StatusOK)

	f.client.PrependReactor("delete", "machines", func(ktesting.Action) (bool, runtime.Object, error) {
		if err := f.client.Tracker().Delete(storage.SchemeGroupVersion.WithResource("volumes"), v.Namespace, v.Name); err != nil {
			t.Fatal(err)
		}
		return false, nil, nil
	})
	if err := f.attempt(ctx, store); err != nil {
		t.Fatal(err)
	}
	manifest(http.MethodGet, digest, http.StatusNotFound)
}
