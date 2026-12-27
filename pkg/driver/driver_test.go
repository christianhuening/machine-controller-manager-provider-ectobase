// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned/fake"
	"github.com/ectobase/ectobase/pkg/ocidisk"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	registryserver "github.com/google/go-containerregistry/pkg/registry"
	v1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	ktesting "k8s.io/client-go/testing"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/driver"
)

func request() *mcm.CreateMachineRequest {
	return &mcm.CreateMachineRequest{
		Machine: &machine.Machine{ObjectMeta: metav1.ObjectMeta{Name: "worker-1", Namespace: "shoot--foo--bar", UID: "original-uid"}},
		MachineClass: &machine.MachineClass{ObjectMeta: metav1.ObjectMeta{Name: "pool-z1-abcd", Namespace: "shoot--foo--bar"}, Provider: "ectobase", ProviderSpec: runtime.RawExtension{Raw: []byte(`{
 "clusterID":"shoot-uid","machineClass":"small","network":"blue","networkClass":"evpn","cellSelector":{"zone":"zone-a"},
 "image":"registry.example.org/images/linux:1.0","imagePullSecret":"images","volumeClass":"ceph","rootSize":"20Gi",
 "region":"local","zone":"zone-a"}`)}},
		Secret: &v1.Secret{Data: map[string][]byte{
			"endpoint": []byte("https://central.example.org"), "namespace": []byte("tenant"), "token": []byte("sensitive"),
			"bootstrapRepository": []byte("registry.example.org/shoot/config"), "bootstrapUsername": []byte("writer"), "bootstrapPassword": []byte("password"),
			"bootstrapPullSecret": []byte("bootstrap-reader"), "userData": []byte("#cloud-config\n# sensitive"),
		}},
	}
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	got, ok := status.FromError(err)
	if !ok || got.Code() != want {
		t.Fatalf("expected %s, got %v", want, err)
	}
}

func TestGetMachineStatusConfirmsAbsence(t *testing.T) {
	c := fake.NewSimpleClientset()
	d := driver.WithClients(c, nil)
	req := request()
	_, err := d.GetMachineStatus(context.Background(), &mcm.GetMachineStatusRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret})
	wantCode(t, err, codes.NotFound)
}

type registry map[string]string

func (s registry) Publish(_ context.Context, name, uid string, data []byte) (string, error) {
	s[uid] = string(data)
	return "registry.example.org/shoot/config@sha256:" + strings.Repeat("1", 64), nil
}
func (s registry) Delete(_ context.Context, name, uid string) error { delete(s, uid); return nil }

func TestCreateBootsFromRootWithPrivateConfigDrive(t *testing.T) {
	c := fake.NewSimpleClientset()
	store := registry{}
	d := driver.WithClients(c, store)
	req := request()
	ctx := t.Context()
	result, err := d.CreateMachine(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	if result.NodeName != "worker-1" || result.ProviderID != "ectobase://tenant/worker-1/original-uid" {
		t.Fatalf("unexpected identity %+v", result)
	}
	vm, err := c.ComputeV1alpha1().Machines("tenant").Get(ctx, "worker-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	spec := vm.Spec
	if spec.Power != "On" || spec.MachineClassRef.Name != "small" || spec.CellSelector.MatchLabels["zone"] != "zone-a" || len(spec.Interfaces) != 1 || spec.Interfaces[0].Attachment.Ref.Name != "blue" || spec.Interfaces[0].Attachment.ClassName != "evpn" || spec.Interfaces[0].Attachment.Ref.APIGroup != "evpn.ectobase.dev" {
		t.Fatalf("wrong VM: %+v", spec)
	}
	if len(spec.Volumes) != 2 || spec.Volumes[0].Name != "root" || spec.Volumes[1].Name != "bootstrap" {
		t.Fatalf("wrong boot order: %+v", spec.Volumes)
	}
	for i, disk := range spec.Volumes {
		v, err := c.StorageV1alpha1().Volumes("tenant").Get(ctx, disk.VolumeRef.Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if v.Spec.VolumeClassRef.Name != "ceph" {
			t.Error("wrong volume class")
		}
		image := v.Spec.Source.Image
		if i == 0 && (image.Reference != "registry.example.org/images/linux:1.0" || image.PullSecretRef.Name != "images" || v.Spec.Size.String() != "20Gi") {
			t.Errorf("wrong root: %+v", v.Spec)
		}
		if i == 1 && (!strings.Contains(image.Reference, "/config@sha256:") || image.PullSecretRef.Name != "bootstrap-reader" || store["original-uid"] != "#cloud-config\n# sensitive") {
			t.Error("wrong bootstrap data or import")
		}
	}
	raw, _ := json.Marshal(c.Actions())
	if strings.Contains(string(raw), "sensitive") {
		t.Fatal("exposed credentials to Machine readers")
	}
	result2, err := d.GetMachineStatus(ctx, &mcm.GetMachineStatusRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret})
	if err != nil || result2.ProviderID != result.ProviderID || result2.NodeName != result.NodeName {
		t.Fatalf("status: %+v %v", result2, err)
	}
}

func TestCreateResumesAfterDiskCreationAndLostReply(t *testing.T) {
	ctx := t.Context()
	c := fake.NewSimpleClientset()
	req := request()
	d := driver.WithClients(c, registry{})
	var first = true
	c.PrependReactor("create", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		if first {
			first = false
			return true, nil, apierrors.NewServiceUnavailable("test failure")
		}
		return false, nil, nil
	})
	_, err := d.CreateMachine(ctx, req)
	wantCode(t, err, codes.Unavailable)
	for range 2 {
		if _, err := d.CreateMachine(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	list, err := c.StorageV1alpha1().Volumes("tenant").List(ctx, metav1.ListOptions{})
	if err != nil || len(list.Items) != 2 {
		t.Fatalf("expected the original two disks: %v", err)
	}
}

func TestInvalidInputNeverCreatesInfrastructure(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*mcm.CreateMachineRequest)
	}{
		{"missing secret", func(r *mcm.CreateMachineRequest) { r.Secret = nil }},
		{"wrong provider", func(r *mcm.CreateMachineRequest) { r.MachineClass.Provider = "other" }},
		{"missing UID", func(r *mcm.CreateMachineRequest) { r.Machine.UID = "" }},
		{"missing token", func(r *mcm.CreateMachineRequest) { delete(r.Secret.Data, "token") }},
		{"plaintext endpoint", func(r *mcm.CreateMachineRequest) { r.Secret.Data["endpoint"] = []byte("http://central") }},
		{"missing bootstrap", func(r *mcm.CreateMachineRequest) { delete(r.Secret.Data, "userData") }},
		{"unresolved bootstrap", func(r *mcm.CreateMachineRequest) { r.Secret.Data["userData"] = []byte("<<BOOTSTRAP_TOKEN>>") }},
		{"large bootstrap", func(r *mcm.CreateMachineRequest) { r.Secret.Data["userData"] = make([]byte, 1<<20+1) }},
		{"missing pull secret", func(r *mcm.CreateMachineRequest) { delete(r.Secret.Data, "bootstrapPullSecret") }},
		{"invalid namespace", func(r *mcm.CreateMachineRequest) { r.Secret.Data["namespace"] = []byte("../other") }},
		{"unknown field", func(r *mcm.CreateMachineRequest) {
			r.MachineClass.ProviderSpec.Raw = bytes.Replace(r.MachineClass.ProviderSpec.Raw, []byte(`"rootSize"`), []byte(`"unknown":true,"rootSize"`), 1)
		}},
		{"untagged image", func(r *mcm.CreateMachineRequest) {
			r.MachineClass.ProviderSpec.Raw = bytes.Replace(r.MachineClass.ProviderSpec.Raw, []byte(":1.0"), nil, 1)
		}},
		{"zero capacity", func(r *mcm.CreateMachineRequest) {
			r.MachineClass.ProviderSpec.Raw = bytes.Replace(r.MachineClass.ProviderSpec.Raw, []byte("20Gi"), []byte("0Gi"), 1)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := fake.NewSimpleClientset()
			store := registry{}
			req := request()
			test.change(req)
			_, err := driver.WithClients(c, store).CreateMachine(t.Context(), req)
			wantCode(t, err, codes.InvalidArgument)
			if strings.Contains(err.Error(), "sensitive") || len(store) != 0 || len(c.Actions()) != 0 {
				t.Fatal("secret disclosure or central side effects")
			}
		})
	}
}

func TestStatusUsesOriginalIdentityAcrossSeedRestoreButRejectsCollisions(t *testing.T) {
	ctx := t.Context()
	c := fake.NewSimpleClientset()
	d := driver.WithClients(c, registry{})
	req := request()
	created, err := d.CreateMachine(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	get := &mcm.GetMachineStatusRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret}
	req.Machine.UID = "recreated-uid"
	_, err = d.GetMachineStatus(ctx, get)
	wantCode(t, err, codes.AlreadyExists)
	req.Machine.Spec.ProviderID = created.ProviderID
	restored, err := d.GetMachineStatus(ctx, get)
	if err != nil || restored.ProviderID != created.ProviderID {
		t.Fatalf("restore status: %+v %v", restored, err)
	}
	req.MachineClass.ProviderSpec.Raw = bytes.Replace(req.MachineClass.ProviderSpec.Raw, []byte("shoot-uid"), []byte("different-shoot"), 1)
	_, err = d.GetMachineStatus(ctx, get)
	wantCode(t, err, codes.AlreadyExists)
	req.Machine.Spec.ProviderID = "ectobase://different/worker-1/original-uid"
	_, err = d.GetMachineStatus(ctx, get)
	wantCode(t, err, codes.InvalidArgument)
}

func TestOrphanListKeepsDiskOnlyAttemptsVisibleAndFiltersOtherShoots(t *testing.T) {
	c := fake.NewSimpleClientset()
	ctx := t.Context()
	d := driver.WithClients(c, registry{})
	req := request()
	created, err := d.CreateMachine(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	other := request()
	other.Machine.Name = "worker-2"
	other.Machine.UID = "other-uid"
	other.MachineClass.ProviderSpec.Raw = bytes.Replace(other.MachineClass.ProviderSpec.Raw, []byte("shoot-uid"), []byte("another-shoot"), 1)
	if _, err := d.CreateMachine(ctx, other); err != nil {
		t.Fatal(err)
	}
	for i := range 2 {
		if i == 1 {
			if err := c.ComputeV1alpha1().Machines("tenant").Delete(ctx, "worker-1", metav1.DeleteOptions{}); err != nil {
				t.Fatal(err)
			}
		}
		list, err := d.ListMachines(ctx, &mcm.ListMachinesRequest{MachineClass: req.MachineClass, Secret: req.Secret})
		if err != nil || len(list.MachineList) != 1 || list.MachineList[created.ProviderID] != "worker-1" {
			t.Fatalf("orphan visibility: %+v %v", list, err)
		}
	}
}

func TestOrphanDeletionWaitsForReleaseAndUsesUIDPreconditions(t *testing.T) {
	ctx := t.Context()
	c := fake.NewSimpleClientset()
	store := registry{}
	d := driver.WithClients(c, store)
	req := request()
	created, err := d.CreateMachine(ctx, req)
	if err != nil {
		t.Fatal(err)
	}
	// Model central's finalizer by keeping the Machine after accepting DELETE.
	machines := c.ComputeV1alpha1().Machines("tenant")
	vm, err := machines.Get(ctx, "worker-1", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	vm.UID = "central-uid"
	if _, err := machines.Update(ctx, vm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	var hold = true
	c.PrependReactor("delete", "machines", func(a ktesting.Action) (bool, runtime.Object, error) {
		if !hold {
			return false, nil, nil
		}
		pre := a.(ktesting.DeleteAction).GetDeleteOptions().Preconditions
		if pre == nil || pre.UID == nil || *pre.UID != "central-uid" {
			t.Error("missing central UID precondition")
		}
		return true, nil, nil
	})
	req.Machine.UID = ""
	req.Machine.Spec.ProviderID = created.ProviderID
	del := &mcm.DeleteMachineRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret}
	_, err = d.DeleteMachine(ctx, del)
	wantCode(t, err, codes.Unavailable)
	disks, err := c.StorageV1alpha1().Volumes("tenant").List(ctx, metav1.ListOptions{})
	if err != nil || len(disks.Items) != 2 || len(store) != 1 {
		t.Fatal("removed disks before VM release")
	}
	hold = false
	for range 2 {
		if _, err := d.DeleteMachine(ctx, del); err != nil {
			t.Fatal(err)
		}
	}
	disks, err = c.StorageV1alpha1().Volumes("tenant").List(ctx, metav1.ListOptions{})
	if err != nil || len(disks.Items) != 0 || len(store) != 0 {
		t.Fatal("leaked disks")
	}
	if _, err := machines.Get(ctx, "worker-1", metav1.GetOptions{}); !apierrors.IsNotFound(err) {
		t.Fatal("VM still present")
	}
}

func TestAFullLengthMachineNameProducesValidDiskNames(t *testing.T) {
	c := fake.NewSimpleClientset()
	req := request()
	req.Machine.Name = strings.Repeat("x", 63)
	d := driver.WithClients(c, registry{})
	if _, err := d.CreateMachine(t.Context(), req); err != nil {
		t.Fatal(err)
	}
	volumes, err := c.StorageV1alpha1().Volumes("tenant").List(t.Context(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range volumes.Items {
		if len(v.Name) > 63 {
			t.Fatalf("central will reject %q", v.Name)
		}
	}
	if _, err := d.DeleteMachine(t.Context(), &mcm.DeleteMachineRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret}); err != nil {
		t.Fatal(err)
	}
	volumes, err = c.StorageV1alpha1().Volumes("tenant").List(t.Context(), metav1.ListOptions{})
	if err != nil || len(volumes.Items) != 0 {
		t.Fatal("leaked disks")
	}
}

func TestNameCollisionCannotAdoptDeleteOrProvision(t *testing.T) {
	c := fake.NewSimpleClientset(&compute.Machine{ObjectMeta: metav1.ObjectMeta{Name: "worker-1", Namespace: "tenant", UID: "foreign"}})
	store := registry{}
	d := driver.WithClients(c, store)
	req := request()
	_, err := d.CreateMachine(t.Context(), req)
	wantCode(t, err, codes.AlreadyExists)
	_, err = d.DeleteMachine(t.Context(), &mcm.DeleteMachineRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret})
	wantCode(t, err, codes.FailedPrecondition)
	for _, a := range c.Actions() {
		if a.GetVerb() != "get" {
			t.Errorf("unexpected %s on foreign name", a.GetVerb())
		}
	}
	if len(store) != 0 {
		t.Fatal("published bootstrap before confirming name")
	}
}

func TestMCMOptionalOperationsDoNotBlockDrain(t *testing.T) {
	var d mcm.Driver = driver.WithClients(fake.NewSimpleClientset(), registry{})
	_, err := d.InitializeMachine(t.Context(), &mcm.InitializeMachineRequest{})
	wantCode(t, err, codes.Unimplemented)
	resp, err := d.GetVolumeIDs(t.Context(), &mcm.GetVolumeIDsRequest{PVSpecs: []*v1.PersistentVolumeSpec{{PersistentVolumeSource: v1.PersistentVolumeSource{CSI: &v1.CSIPersistentVolumeSource{Driver: "other.example", VolumeHandle: "foreign"}}}}})
	if err != nil || len(resp.VolumeIDs) != 0 {
		t.Errorf("foreign PV must be ignored, got %+v %v", resp, err)
	}
}

func TestRealClientUsesCurrentSecretAndRedactsFailures(t *testing.T) {
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path != "/apis/compute.ectobase.dev/v1alpha1/namespaces/tenant/machines/worker-1" {
			t.Errorf("path %s", r.URL.Path)
		}
		if r.Header.Get("Authorization") != "Bearer rotated" {
			w.WriteHeader(403)
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"Forbidden","code":403,"message":"sensitive"}`)
			return
		}
		fmt.Fprint(w, `{"apiVersion":"compute.ectobase.dev/v1alpha1","kind":"Machine","metadata":{"name":"worker-1","namespace":"tenant","labels":{"gardener.ectobase.dev/cluster":"shoot-uid","gardener.ectobase.dev/machine-uid":"original-uid","gardener.ectobase.dev/machine":"worker-1"}}}`)
	}))
	defer server.Close()
	req := request()
	req.Secret.Data["caBundle"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	req.Secret.Data["endpoint"] = []byte(server.URL)
	d := driver.New()
	get := &mcm.GetMachineStatusRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret}
	_, err := d.GetMachineStatus(t.Context(), get)
	wantCode(t, err, codes.PermissionDenied)
	if strings.Contains(err.Error(), "sensitive") {
		t.Fatal("central response leaked into Machine status")
	}
	req.Secret.Data["token"] = []byte("rotated")
	result, err := d.GetMachineStatus(t.Context(), get)
	if err != nil || result.NodeName != "worker-1" {
		t.Fatalf("status after rotation: %+v %v", result, err)
	}
}

func TestProductionDriverPublishesBeforeRequestingVM(t *testing.T) {
	ctx := t.Context()
	handler := registryserver.New(registryserver.Logger(log.New(io.Discard, "", 0)))
	registry := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if user, password, ok := r.BasicAuth(); !ok || user != "writer" || password != "password" {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		handler.ServeHTTP(w, r)
	}))
	defer registry.Close()
	var mu sync.Mutex
	var objects []string
	central := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodGet {
			w.WriteHeader(404)
			fmt.Fprint(w, `{"apiVersion":"v1","kind":"Status","code":404,"reason":"NotFound"}`)
			return
		}
		var raw map[string]any
		if err := json.NewDecoder(r.Body).Decode(&raw); err != nil {
			t.Error(err)
			w.WriteHeader(400)
			return
		}
		mu.Lock()
		objects = append(objects, raw["kind"].(string))
		mu.Unlock()
		if strings.Contains(r.URL.Path, "volumes") {
			ref := raw["spec"].(map[string]any)["source"].(map[string]any)["image"].(map[string]any)["reference"].(string)
			if strings.Contains(ref, "/bootstrap@") {
				if _, err := ocidisk.Resolve(ctx, ref, "", ocidisk.Options{Client: registry.Client(), Auth: &ocidisk.Auth{Username: "writer", Password: "password"}}); err != nil {
					t.Error(err)
				}
			}
		}
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(raw)
	}))
	defer central.Close()
	r := request()
	r.Secret.Data["caBundle"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: central.Certificate().Raw})
	r.Secret.Data["endpoint"] = []byte(central.URL)
	r.Secret.Data["bootstrapRepository"] = []byte(strings.TrimPrefix(registry.URL, "https://") + "/private/bootstrap")
	r.Secret.Data["bootstrapCA"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: registry.Certificate().Raw})
	if _, err := driver.New().CreateMachine(ctx, r); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if strings.Join(objects, ",") != "Volume,Volume,Machine" {
		t.Errorf("created %v", objects)
	}
}
