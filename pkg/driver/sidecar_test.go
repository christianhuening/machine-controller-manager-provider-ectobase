// SPDX-License-Identifier: Apache-2.0

package driver_test

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	compute "github.com/ectobase/ectobase/api/compute/v1alpha1"
	storage "github.com/ectobase/ectobase/api/storage/v1alpha1"
	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/ectobase/ectobase/pkg/sim"
	machine "github.com/gardener/machine-controller-manager/pkg/apis/machine/v1alpha1"
	mcm "github.com/gardener/machine-controller-manager/pkg/util/provider/driver"
	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/util/retry"
	tokenapi "k8s.io/cluster-bootstrap/token/api"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"
	"sigs.k8s.io/yaml"

	"github.com/ectobase/machine-controller-manager-provider-ectobase/internal/testutil"
	"github.com/ectobase/machine-controller-manager-provider-ectobase/pkg/provider"
)

// exerciseSidecar runs the built MCM provider with seed and Shoot APIs on
// the disposable simulator cluster. The driver's only Central credentials
// still come from the tenant Secret. No kubelet or OS runs in this test.
func exerciseSidecar(t *testing.T, env *sim.Env, req *mcm.CreateMachineRequest, registry *registryServer) {
	t.Helper()
	ctx := t.Context()
	cfg := env.Central().Config()
	if _, err := envtest.InstallCRDs(cfg, envtest.CRDInstallOptions{Paths: []string{filepath.Join(os.Getenv("MCM_DIR"), "kubernetes", "crds")}, ErrorIfPathMissing: true}); err != nil {
		t.Fatal(err)
	}
	scheme := runtime.NewScheme()
	for _, register := range []func(*runtime.Scheme) error{core.AddToScheme, machine.AddToScheme, compute.AddToScheme, storage.AddToScheme} {
		if err := register(scheme); err != nil {
			t.Fatal(err)
		}
	}
	metav1.AddToGroupVersion(scheme, machine.SchemeGroupVersion)
	api, err := client.New(cfg, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatal(err)
	}
	create := func(obj client.Object) {
		t.Helper()
		if err := api.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	class := &machine.MachineClass{}
	raw, err := os.ReadFile("../../example/machineclass.yaml")
	if err != nil {
		t.Fatal(err)
	}
	if err := yaml.UnmarshalStrict(raw, class); err != nil {
		t.Fatal(err)
	}
	class.ProviderSpec = req.MachineClass.ProviderSpec
	ns := class.Namespace
	create(&core.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}})
	data := maps.Clone(req.Secret.Data)
	delete(data, "userData")
	create(&core.Secret{ObjectMeta: metav1.ObjectMeta{Name: class.CredentialsSecretRef.Name, Namespace: ns}, Data: data})
	create(&core.Secret{ObjectMeta: metav1.ObjectMeta{Name: class.SecretRef.Name, Namespace: ns}, Data: map[string][]byte{"userData": []byte("#cloud-config\nhostname: <<MACHINE_NAME>>\n# token=<<BOOTSTRAP_TOKEN>>\n")}})
	create(class)
	seed := &machine.Machine{ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: "shoot--demo--test-pool-z1-abcd-abcde"}, Spec: machine.MachineSpec{Class: machine.ClassSpec{Kind: "MachineClass", Name: class.Name}}}
	create(seed)
	startProvider(t, env, ns)
	key := client.ObjectKeyFromObject(seed)
	vm := &compute.Machine{}
	tenantKey := client.ObjectKey{Namespace: "tenant-a", Name: seed.Name}
	if err := wait.PollUntilContextTimeout(ctx, time.Second, 80*time.Second, true, func(ctx context.Context) (bool, error) {
		if err := api.Get(ctx, key, seed); err != nil {
			return false, err
		}
		if err := api.Get(ctx, tenantKey, vm); err != nil {
			return false, client.IgnoreNotFound(err)
		}
		return seed.Spec.ProviderID != "" && vm.Status.State == compute.MachineStateRunning, nil
	}); err != nil {
		t.Fatalf("sidecar did not launch VM: %v (phase %q, operation %q, VM %q)", err, seed.Status.CurrentStatus.Phase, seed.Status.LastOperation.Description, vm.Status.State)
	}
	if seed.Spec.ProviderID != provider.ID(vm.Namespace, seed.Name, string(seed.UID)) || seed.Labels[machine.NodeLabelKey] != seed.Name || len(vm.Spec.Volumes) != 2 {
		t.Fatal("incorrect MCM node binding")
	}
	config := &storage.Volume{}
	if err := api.Get(ctx, client.ObjectKey{Namespace: vm.Namespace, Name: vm.Spec.Volumes[1].VolumeRef.Name}, config); err != nil {
		t.Fatal(err)
	}
	url := config.Spec.Source.Image.Reference
	_, digest, ok := strings.Cut(url, "@")
	if !ok || digest == "" {
		t.Fatal("expected a digest-pinned bootstrap image")
	}
	tag := "mcm-" + string(seed.UID)
	registry.checkManifest(t, http.MethodGet, tag, http.StatusOK)
	registry.checkManifest(t, http.MethodGet, digest, http.StatusOK)
	art, err := ocidisk.Resolve(ctx, url, "", ocidisk.Options{Client: registry.Client(), Auth: &ocidisk.Auth{Username: "reader", Password: "pull-only"}})
	if err != nil {
		t.Fatal(err)
	}
	disk, err := art.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	image, err := io.ReadAll(disk)
	disk.Close()
	if err != nil {
		t.Fatal(err)
	}
	payload, meta := testutil.ReadDrive(t, image)
	if !bytes.Contains(meta, []byte(seed.UID)) || !bytes.Contains(payload, []byte("hostname: "+seed.Name+"\n")) || bytes.Contains(payload, []byte("<<")) {
		t.Fatal("unresolved MCM template")
	}
	_, token, found := strings.Cut(strings.TrimSpace(string(payload)), "# token=")
	if !found || len(token) != 23 || token[6] != '.' {
		t.Fatal("invalid bootstrap token shape")
	}
	tokenKey := client.ObjectKey{Namespace: metav1.NamespaceSystem, Name: "bootstrap-token-" + token[:6]}
	issued := &core.Secret{}
	if err := api.Get(ctx, tokenKey, issued); err != nil {
		t.Fatal("missing issued token")
	}
	if issued.Type != tokenapi.SecretTypeBootstrapToken || string(issued.Data[tokenapi.BootstrapTokenIDKey]) != token[:6] || string(issued.Data[tokenapi.BootstrapTokenSecretKey]) != token[7:] {
		t.Fatal("payload differs from the issued bootstrap token")
	}

	// Only a test kubelet would register a Node. Supply the Ready event to
	// check MCM's transition and token revocation independently of guest boot.
	node := &core.Node{ObjectMeta: metav1.ObjectMeta{Name: seed.Name}, Spec: core.NodeSpec{ProviderID: seed.Spec.ProviderID}}
	create(node)
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		if err := api.Get(ctx, client.ObjectKeyFromObject(node), node); err != nil {
			return err
		}
		node.Status.Conditions = []core.NodeCondition{{Type: core.NodeReady, Status: core.ConditionTrue, LastHeartbeatTime: metav1.Now(), LastTransitionTime: metav1.Now()}}
		return api.Status().Update(ctx, node)
	}); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, time.Second, time.Minute, true, func(ctx context.Context) (bool, error) {
		if err := api.Get(ctx, key, seed); err != nil {
			return false, err
		}
		return seed.Status.CurrentStatus.Phase == machine.MachineRunning, nil
	}); err != nil {
		t.Fatalf("MCM did not recognize the synthetic Node: %v (phase %q)", err, seed.Status.CurrentStatus.Phase)
	}
	if err := api.Get(ctx, tokenKey, &core.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatal("bootstrap token still valid after MCM marked the worker Running")
	}

	// Force the real MCM to persist a failed deletion response after the
	// Central Machine has gone, then let its next provider call recover.
	registry.blockDeletes.Store(true)
	defer registry.blockDeletes.Store(false)
	if err := api.Delete(ctx, seed); err != nil {
		t.Fatal(err)
	}
	if err := wait.PollUntilContextTimeout(ctx, time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		if err := api.Get(ctx, key, seed); err != nil {
			return false, err
		}
		op := seed.Status.LastOperation
		return op.State == machine.MachineStateFailed && op.Type == machine.MachineOperationDelete && strings.Contains(op.Description, "removing bootstrap manifest"), nil
	}); err != nil {
		t.Fatalf("MCM did not report registry outage: %v (operation %q)", err, seed.Status.LastOperation.Description)
	}
	state := seed.Status.LastKnownState
	if !strings.Contains(state, `"machine":{"absent":true}`) || !strings.Contains(state, string(config.UID)) ||
		strings.Contains(state, token) || strings.Contains(state, digest) {
		t.Fatal("expected MCM to persist the deletion identities without bootstrap data")
	}
	if err := api.Get(ctx, tenantKey, &compute.Machine{}); !apierrors.IsNotFound(err) {
		t.Fatal("registry cleanup ran before Machine release")
	}
	if err := api.Get(ctx, client.ObjectKeyFromObject(config), &storage.Volume{}); err != nil {
		t.Fatal("lost the bootstrap Volume during a registry outage")
	}
	registry.blockDeletes.Store(false)
	if err := wait.PollUntilContextTimeout(ctx, time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		err := api.Get(ctx, key, seed)
		return apierrors.IsNotFound(err), client.IgnoreNotFound(err)
	}); err != nil {
		t.Fatalf("MCM cleanup stalled: %v (phase %q, operation %q)", err, seed.Status.CurrentStatus.Phase, seed.Status.LastOperation.Description)
	}
	if err := api.Get(ctx, client.ObjectKey{Name: seed.Name}, &core.Node{}); !apierrors.IsNotFound(err) {
		t.Fatal("node survived deletion")
	}
	if err := api.Get(ctx, tenantKey, &compute.Machine{}); !apierrors.IsNotFound(err) {
		t.Fatal("orphan Machine after MCM deletion")
	}
	registry.checkManifest(t, http.MethodGet, tag, http.StatusNotFound)
	registry.checkManifest(t, http.MethodGet, digest, http.StatusNotFound)
	for _, disk := range vm.Spec.Volumes {
		if err := api.Get(ctx, client.ObjectKey{Namespace: tenantKey.Namespace, Name: disk.VolumeRef.Name}, &storage.Volume{}); !apierrors.IsNotFound(err) {
			t.Fatal("orphan Volume after MCM deletion")
		}
	}
}

func startProvider(t *testing.T, env *sim.Env, namespace string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := listener.Addr().(*net.TCPAddr).Port
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	kubeconfig := filepath.Join(env.Dir(), "central.kubeconfig")
	ctx, cancel := context.WithCancel(t.Context())
	cmd := exec.CommandContext(ctx, os.Getenv("ECTOBASE_TEST_DRIVER"), "--control-kubeconfig="+kubeconfig, "--target-kubeconfig="+kubeconfig,
		"--namespace="+namespace, "--leader-elect=false", "--address=127.0.0.1", fmt.Sprintf("--port=%d", port), "--v=2")
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cancel()
		if err := cmd.Wait(); err != nil && cmd.ProcessState != nil && cmd.ProcessState.Exited() {
			t.Errorf("provider exited unexpectedly: %v", err)
		}
	})
}
