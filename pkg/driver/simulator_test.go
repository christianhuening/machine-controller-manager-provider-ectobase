// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"encoding/pem"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	evpn "github.com/ectobase/ectobase-provider-evpn/api/v1alpha1"
	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/ectobase/ectobase/pkg/sim"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/driver"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

// TestCentralSimulator exercises real API admission, retry and deletion in
// central. The simulator has no guest, EVPN controller or OCI import backend.
func TestCentralSimulator(t *testing.T) {
	if os.Getenv("ECTOBASE_TEST_DRIVER") == "" {
		t.Skip("use make simulator with ECTOBASE_SIM_BINARY and ECTOBASE_SIM_KUBERNETES_BINARIES")
	}
	dir := os.Getenv("ECTOBASE_TEST_DIR")
	if dir == "" {
		dir = filepath.Join(t.TempDir(), "sim")
	} else {
		// Never reuse a directory that may contain another simulator's data.
		if err := os.Mkdir(dir, 0700); err != nil {
			t.Fatal(err)
		}
		defer os.RemoveAll(dir)
	}
	ctx := t.Context()
	env, err := sim.Start(ctx, sim.Options{Cells: 1, HostsPerCell: 1, Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := env.Stop(); err != nil {
			t.Error(err)
		}
	}()
	c, err := versioned.NewForConfig(env.Central().Config())
	if err != nil {
		t.Fatal(err)
	}
	cfg := env.Central().Config()
	d := driver.New()
	req := request()
	registry := privateRegistry(t)
	repo := strings.TrimPrefix(registry.URL, "https://") + "/private/bootstrap"
	req.Secret.Data["bootstrapRepository"] = []byte(repo)
	req.Secret.Data["bootstrapCA"] = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: registry.Certificate().Raw})
	req.Secret.Data["namespace"] = []byte("tenant-a")
	req.Secret.Data["endpoint"] = []byte(cfg.Host)
	req.Secret.Data["caBundle"] = cfg.CAData
	req.Secret.Data["token"] = []byte(tenantToken(t, cfg))
	addRegistryReaders(t, cfg, strings.TrimPrefix(registry.URL, "https://"))
	var spec provider.Spec
	if err := json.Unmarshal(req.MachineClass.ProviderSpec.Raw, &spec); err != nil {
		t.Fatal(err)
	}
	spec.VolumeClass = sim.VolumeClass
	spec.MachineClass = sim.MachineClass
	networkClient, network := installNetwork(t, cfg)
	spec.NetworkClass = sim.NetworkClass
	spec.NetworkUID = string(network.UID)
	spec.CellSelector = map[string]string{"cell": env.Cells()[0].Name()}
	req.MachineClass.ProviderSpec.Raw, err = json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if !t.Run("provider_binary", func(t *testing.T) { exerciseSidecar(t, env, req, registry) }) {
		return
	}
	for range 2 {
		out, err := d.CreateMachine(ctx, req)
		if err != nil {
			t.Fatal(err)
		}
		if out.ProviderID != "ectobase://tenant-a/worker-1/original-uid" {
			t.Errorf("unexpected provider ID %s", out.ProviderID)
		}
	}
	state, err := d.GetMachineStatus(ctx, &mcm.GetMachineStatusRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret})
	if err != nil {
		t.Fatal(err)
	}
	vm, err := c.ComputeV1alpha1().Machines("tenant-a").Get(ctx, req.Machine.Name, metav1.GetOptions{})
	if err != nil || len(vm.Spec.Volumes) != 2 || vm.UID == "" {
		t.Fatalf("expected admitted two-disk Machine: %v", err)
	}
	if err := wait.PollUntilContextTimeout(ctx, time.Second, time.Minute, true, func(ctx context.Context) (bool, error) {
		next, err := c.ComputeV1alpha1().Machines("tenant-a").Get(ctx, req.Machine.Name, metav1.GetOptions{})
		if err != nil {
			return false, err
		}
		vm = next
		return vm.Status.State == compute.MachineStateRunning && vm.Status.Host != "", nil
	}); err != nil {
		t.Fatalf("expected a running simulated machine, got %q: %v", vm.Status.State, err)
	}
	// After a lost reply MCM checks status first. Exercise that read-only
	// adoption path and a direct create retry against a live disk holder.
	adopted, err := d.GetMachineStatus(ctx, &mcm.GetMachineStatusRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret})
	if err != nil || adopted.ProviderID != state.ProviderID {
		t.Fatalf("status-first adoption of running VM: %v", err)
	}
	retry, err := d.CreateMachine(ctx, req)
	if err != nil || retry.ProviderID != state.ProviderID {
		t.Fatalf("retry of running VM: %v", err)
	}
	current, err := c.ComputeV1alpha1().Machines(vm.Namespace).Get(ctx, vm.Name, metav1.GetOptions{})
	if err != nil || current.UID != vm.UID {
		t.Fatalf("running VM changed after retry: %v", err)
	}
	// Check the actual reference carried by Central with the read-only reader.
	// The simulated storage backend itself models the wait without downloading.
	config, err := c.StorageV1alpha1().Volumes("tenant-a").Get(ctx, vm.Spec.Volumes[1].VolumeRef.Name, metav1.GetOptions{})
	if err != nil || config.Spec.Source == nil || config.Spec.Source.Image == nil || config.Status.Holder == nil {
		t.Fatalf("bootstrap not held: %v", err)
	}
	art, err := ocidisk.Resolve(ctx, config.Spec.Source.Image.Reference, "", ocidisk.Options{Client: registry.Client(), Auth: &ocidisk.Auth{Username: "reader", Password: "pull-only"}})
	if err != nil {
		t.Fatal(err)
	}
	disk, err := art.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	contents, err := io.ReadAll(disk)
	disk.Close()
	if err != nil || !bytes.Contains(contents, req.Secret.Data["userData"]) {
		t.Fatal("missing bootstrap data at Central's immutable disk reference")
	}
	list, err := d.ListMachines(ctx, &mcm.ListMachinesRequest{MachineClass: req.MachineClass, Secret: req.Secret})
	if err != nil || len(list.MachineList) != 1 || list.MachineList[state.ProviderID] != vm.Name {
		t.Fatalf("running machine not discoverable: %v", err)
	}
	// Exercise the real DeleteOptions precondition with a stale incarnation.
	stale := types.UID("stale")
	if err := c.ComputeV1alpha1().Machines("tenant-a").Delete(ctx, vm.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &stale}}); !apierrors.IsConflict(err) {
		t.Fatalf("expected delete conflict, got %v", err)
	}
	if err := c.ComputeV1alpha1().Machines("tenant-a").Delete(ctx, vm.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{ResourceVersion: new("0")}}); !apierrors.IsConflict(err) {
		t.Fatalf("expected resource version conflict, got %v", err)
	}
	// Even if the network is lost, the driver must permit cleanup.
	if err := networkClient.Delete(ctx, network); err != nil {
		t.Fatal(err)
	}
	req.Machine.Spec.ProviderID = state.ProviderID
	req.Machine.UID = ""
	del := &mcm.DeleteMachineRequest{Machine: req.Machine, MachineClass: req.MachineClass, Secret: req.Secret}
	if err = wait.PollUntilContextTimeout(ctx, time.Second, time.Minute, true, func(ctx context.Context) (bool, error) {
		_, err := d.DeleteMachine(ctx, del)
		if s, ok := status.FromError(err); err != nil && ok && (s.Code() == codes.Aborted || s.Code() == codes.Unavailable) {
			return false, nil
		}
		return err == nil, err
	}); err != nil {
		t.Fatal(err)
	}
	list, err = d.ListMachines(ctx, &mcm.ListMachinesRequest{MachineClass: req.MachineClass, Secret: req.Secret})
	if err != nil || len(list.MachineList) > 0 {
		t.Errorf("cleanup failed: %v", err)
	}

	for _, v := range vm.Spec.Volumes {
		if _, err := c.StorageV1alpha1().Volumes("tenant-a").Get(ctx, v.VolumeRef.Name, metav1.GetOptions{}); !apierrors.IsNotFound(err) {
			t.Errorf("volume %s remains: %v", v.Name, err)
		}
	}
	check, err := http.NewRequestWithContext(ctx, http.MethodGet, registry.URL+"/v2/private/bootstrap/manifests/mcm-original-uid", nil)
	if err != nil {
		t.Fatal(err)
	}
	check.SetBasicAuth("writer", "password")
	res, err := registry.Client().Do(check)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Errorf("bootstrap manifest remains: %d", res.StatusCode)
	}
}

// tenantToken installs the documented role. Only fixture setup, inspection
// and precondition probes use the simulator's administrative certificate.
func tenantToken(t *testing.T, cfg *rest.Config) string {
	t.Helper()
	ctx := t.Context()
	api, err := client.New(cfg, client.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := api.Create(ctx, &core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "tenant-a"}}); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open("../../example/central-rbac.yaml")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	decoder := yaml.NewYAMLOrJSONDecoder(f, 1024)
	for {
		obj := &unstructured.Unstructured{}
		if err := decoder.Decode(obj); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		if err := api.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	clients, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	token, err := clients.CoreV1().ServiceAccounts("tenant-a").CreateToken(ctx, "gardener-machines", &auth.TokenRequest{}, metav1.CreateOptions{})
	if err != nil {
		t.Fatal(err)
	}
	return token.Status.Token
}

// installNetwork uses the provider CRD. The host simulator has no EVPN
// controller, so the test supplies the status that authorizes attachments.
func installNetwork(t *testing.T, cfg *rest.Config) (client.Client, *evpn.Network) {
	t.Helper()
	path := filepath.Join(os.Getenv("EVPN_DIR"), "config", "crd", "bases", "evpn.ectobase.dev_networks.yaml")
	if _, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: []string{path}, ErrorIfPathMissing: true}); err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	if err := evpn.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	c, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	n := &evpn.Network{ObjectMeta: metav1.ObjectMeta{Name: "blue", Namespace: "tenant-a"}, Spec: evpn.NetworkSpec{CIDR: "10.12.0.0/24"}}
	if err := c.Create(t.Context(), n); err != nil {
		t.Fatal(err)
	}
	n.Status = evpn.NetworkStatus{VNI: 7, MTU: 1400, Conditions: []metav1.Condition{{Type: evpn.ConditionReady, Status: metav1.ConditionTrue, Reason: "Allocated", LastTransitionTime: metav1.Now()}}}
	if err := c.Status().Update(t.Context(), n); err != nil {
		t.Fatal(err)
	}
	return c, n
}

func addRegistryReaders(t *testing.T, cfg *rest.Config, registryHost string) {
	t.Helper()
	api, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	for name, host := range map[string]string{"images": "registry.example.org", "bootstrap-reader": registryHost} {
		data, err := json.Marshal(map[string]any{"auths": map[string]any{host: map[string]string{"username": "reader", "password": "pull-only"}}})
		if err != nil {
			t.Fatal(err)
		}
		secret := &core.Secret{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "tenant-a"}, Type: core.SecretTypeDockerConfigJson, Data: map[string][]byte{core.DockerConfigJsonKey: data}}
		if _, err := api.CoreV1().Secrets("tenant-a").Create(t.Context(), secret, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
}
