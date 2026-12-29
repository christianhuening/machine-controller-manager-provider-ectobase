# Machine Controller Manager provider for Ectobase

This is the out-of-tree [Gardener MCM](https://github.com/gardener/machine-controller-manager/tree/v0.63.1) provider for Ectobase. It runs in the Shoot control plane on a seed. The [companion extension](https://github.com/ectobase/gardener-extension-provider-ectobase) installs the sidecar and generates MachineClasses. The driver creates tenant Machines and persistent Volumes in central.

**Experimental.** Tested with the Ectobase [v1alpha1 client at 759b039](https://github.com/ectobase/ectobase/tree/759b039112afe90748dec180d66cbb2c706c6c1f) and MCM v0.63.1. A real guest and Shoot join still need [qualification](https://github.com/ectobase/gardener-extension-provider-ectobase/issues/1). There is no Ectobase CSI driver here. MCM ignores unrelated PVs during drain.

## Before provisioning

1. Reserve an Ectobase tenant namespace per Shoot. Grant the identity in [central-rbac.yaml](example/central-rbac.yaml) access there. The role includes read access to EVPN Networks. For a managed network the extension also needs create and delete. See its installation guide.
2. Select an existing compute MachineClass, an EVPN Network with working **external routing and DNS**, and a persistent VolumeClass supporting private `oci-disk` imports. Stock EVPN provides an isolated L2 segment. The guest must reach the Shoot API, the VPN and image registries.
3. Publish a UEFI guest as an [Ectobase OCI disk](https://ectobase.dev/providers/disk-artifact/). Use virtio drivers and an OS extension that consumes the delivered user data. Configure cloud-init to prefer ConfigDrive before NoCloud. The hypervisor also provides an empty `cidata` disk. For Ignition use the OpenStack platform and ensure the OS sets the hostname from the supplied machine name. Test this with the exact guest image.
4. Reserve a **private** OCI repository for bootstrap disks, with HTTPS, manifest deletion, exclusive writer access and garbage collection. Use a separate read-only `kubernetes.io/dockerconfigjson` Secret in central. Add its namespace to the volume provider's `secretNamespaces`. The driver checks that anonymous manifest access is denied before publishing. A registry that hides denied requests behind HTTP 404 fails this check. Do not rely on that probe alone for isolation.
5. Supply the following data in the Gardener credentials Secret. The Secret is operator-trusted and selects endpoints. Restrict its writers and the workload's network egress. Never put credentials in the MachineClass.

| Secret key | Value |
| --- | --- |
| `endpoint` | Central Kubernetes HTTPS origin |
| `namespace` | Tenant namespace in central |
| `token` | Central bearer token. Rotate it before expiry |
| `nodeToken` | Separate read-only Central token required by the companion extension for cloud-node |
| `caBundle` | Optional central PEM CA. Defaults to system roots |
| `bootstrapRepository` | Fully qualified OCI path such as `registry.example.org/shoot-a/bootstrap`, without scheme, tag or digest |
| `bootstrapUsername`, `bootstrapPassword` | Credentials for pull, push and manifest deletion on that path only |
| `bootstrapCA` | Optional PEM CA for the registry |
| `bootstrapPullSecret` | Name of the read-only central Secret |

Keep the endpoint, namespace and repository stable for the lifetime of the Shoot. Rotating tokens in place takes effect at the next operation. Do not set `userData` on this Secret. A separate class Secret contains that key. MCM fills in the name and bootstrap token before calling the driver. Never log the merged Secret. Keep MCM verbosity below 4 because [upstream token substitution](https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/userdata.go) logs at that level.

## Lifecycle and diagnosis

The [class example](example/machineclass.yaml) shows the wire format for a single zone. Set a non-empty `cellSelector` that restricts placement to cells in the advertised region and zone. The [design](docs/design.md) explains the identity and disk choices. The extension sets `networkUID` from the observed EVPN Network. The driver requires the same UID and a live, Ready network with an allocated VNI and MTU before writing disks and again before VM creation. Central attaches the network by name, leaving a [race with same-name replacements](https://github.com/ectobase/machine-controller-manager-provider-ectobase/issues/5). Reserve that network until the last worker has been deleted.

The MCM name must be a DNS label of at most 63 bytes. `ectobase://<namespace>/<machine>/<original-uid>` is stable through seed migration. A VM has `root` first and a 2 MiB `bootstrap` Volume second. Both disks must fit the chosen VolumeClass. Config drives carry sensitive data in a raw ISO with the `config-2` label. The registry tag is `mcm-<original-uid>`. The Volume imports by digest. Keep the manifest available through import. Retries reuse the original disk. Replace a worker if its bootstrap token expired before first boot.

Inspect the seed Machine's last operation, then central in the tenant namespace. Do not dump Secrets or bootstrap contents.

```sh
kubectl --context seed -n "$SHOOT_NAMESPACE" get machines.machine.sapcloud.io
kubectl --context central -n "$TENANT" get machines.compute.ectobase.dev,volumes.storage.ectobase.dev \
  -l "gardener.ectobase.dev/cluster=$SHOOT_UID"
```

- **No disks**. Check API permissions, CA certificates, private registry access, allowed hosts and free space in the sidecar's writable memory-backed `/tmp`. Allow at least 64 MiB for concurrent creates.
- **Provisioning**. Check Volume conditions, disk size, pull Secret access and pool compatibility with the chosen cells. For a [disk identity or holder error](docs/design.md#disk-identity-during-provisioning), compare the holder name and UID with the Central Machine. Compare each Volume UID with any earlier record of the disk. Keep the provider as the only writer of generated disk names. A Running VM with no Node points to guest bootstrap, hostname, or connectivity.
- **Deleting**. The driver [waits up to two minutes per call](docs/design.md#deletion-during-scale-down) for normal finalization. It checks the Central Machine and both Volume identities before registry cleanup and each Central DELETE. If MCM saves and replays the driver's `LastKnownState`, later calls reject a changed UID or a resource that reappears after confirmed absence. The state contains only an owner fingerprint, resource UIDs and markers for absent or unread resources. Repeated failures can cause MCM to skip a status update. Orphan and stale-node cleanup also discard the response.

  The driver waits for Central to release the VM, removes the bootstrap tag and manifest by digest, then releases the disks. MCM also discovers disk-only attempts. Do not strip finalizers or edit identity labels. After a force deletion, compare tags and managed resources with current MCM identities before manual cleanup. Apply registry retention and garbage collection to reclaim unreferenced blobs. See [native bootstrap follow-up](https://github.com/ectobase/machine-controller-manager-provider-ectobase/issues/1).

## Development

Use Go 1.27.4 or newer in the 1.27 series and `xorriso` for independent ISO readback. Run `make check` for formatting, module consistency, vet, race tests, a static build and the command-line smoke test. Tests use loopback TLS endpoints and fake Kubernetes clients. No cluster credentials are required. `make image` builds and runs the container with Docker. The binary uses MCM's standard `--control-kubeconfig`, `--target-kubeconfig` and `--namespace` flags.

On Linux, `make simulator` exercises the real Central API, a cell, a simulated host and a private TLS registry. Set `ECTOBASE_SIM_BINARY` to an absolute path to the matching `ectoctl-sim` binary and `ECTOBASE_SIM_KUBERNETES_BINARIES` to the directory containing Kubernetes 1.37.0's kube-apiserver and kube-controller-manager. An optional `ECTOBASE_TEST_DIR` must be a new, short directory path for Unix sockets. The [workflow](.github/workflows/ci.yaml) builds these dependencies. The test installs the MCM and EVPN Network CRDs and supplies a Ready network.

The test runs the built sidecar with both MCM kubeconfigs pointing to the disposable API server using its administrative credentials. The Ectobase driver gets a tenant ServiceAccount token issued for the example role. The test verifies the provider ID, reads the private disk at the digest from the admitted Volume with Ectobase’s OCI library and extracts the user data with `xorriso`. It compares the token with the issued Secret. A synthetic Ready Node then exercises the MCM Running transition, token revocation and cleanup on Machine deletion. The test temporarily blocks registry deletes, checks that MCM saves the bootstrap Volume UID and Machine absence, then verifies removal of the worker's tag, digest and disks after registry recovery.

Direct driver calls check repeat creation, placement, orphan cleanup after network loss and real deletion conflicts. The simulated host does not boot a guest or run EVPN. Storage models the import delay. A real guest, separate clusters and an actual Shoot join remain part of qualification.

GitHub Actions checks pull requests and main. A version tag of the form `v1.2.3` publishes a Linux amd64 image to `ghcr.io/ectobase/machine-controller-manager-provider-ectobase` after verification. Configure the seed to pull the published image before installing the extension.
