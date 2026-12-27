// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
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

	"github.com/ectobase/ectobase/client-go/clientset/versioned"
	"github.com/ectobase/ectobase/pkg/sim"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	auth "k8s.io/api/authentication/v1"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/apimachinery/pkg/util/yaml"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/driver"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

// TestCentralSimulator exercises real API admission, retry and deletion in
// central. The simulator has no guest, EVPN controller or OCI import backend.
func TestCentralSimulator(t *testing.T) {
	if os.Getenv("ECTOBASE_SIM_BINARY") == "" {
		t.Skip("set ECTOBASE_SIM_BINARY and ECTOBASE_SIM_KUBERNETES_BINARIES")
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
	var spec provider.Spec
	if err := json.Unmarshal(req.MachineClass.ProviderSpec.Raw, &spec); err != nil {
		t.Fatal(err)
	}
	spec.VolumeClass = "standard"
	spec.NetworkClass = "standard"
	spec.CellSelector = map[string]string{"cell": "cell-1"}
	req.MachineClass.ProviderSpec.Raw, err = json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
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
	// Exercise the real DeleteOptions precondition with a stale incarnation.
	stale := types.UID("stale")
	if err := c.ComputeV1alpha1().Machines("tenant-a").Delete(ctx, vm.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{UID: &stale}}); !apierrors.IsConflict(err) {
		t.Fatalf("expected delete conflict, got %v", err)
	}
	if err := c.ComputeV1alpha1().Machines("tenant-a").Delete(ctx, vm.Name, metav1.DeleteOptions{Preconditions: &metav1.Preconditions{ResourceVersion: new("0")}}); !apierrors.IsConflict(err) {
		t.Fatalf("expected resource version conflict, got %v", err)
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
	list, err := d.ListMachines(ctx, &mcm.ListMachinesRequest{MachineClass: req.MachineClass, Secret: req.Secret})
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
