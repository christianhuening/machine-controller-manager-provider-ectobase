# A Gardener worker on Ectobase

The provider runs beside Gardener's machine-controller-manager (MCM). It talks to the tenant API on central. Central chooses the cell, host and attachment epochs. The driver never changes a cell, host, grant or fence.

## Lifecycle

1. Read the MachineClass and merged Secret. Validate tenant, image, placement, disk size and the TLS credentials before creating anything. Keep credentials and user data out of provider specs and errors.
2. Use the seed Machine's original UID to distinguish attempts on the same name. Preserve it in the provider ID so restored Machines and MCM's orphan collector can act without the original Kubernetes object.
3. Create a persistent root Volume from the selected OCI image and a private bootstrap Volume. Check the tenant Network UID, VNI, MTU and readiness before provisioning and again after preparing disks. Attach both disks to one central Machine, root first. Report the MCM name as the node name. MCM waits for the node to join.
4. Retry after any partial write. Require ownership by the same Shoot and machine identity before reusing or deleting an object. List only this Shoot's managed machines.
5. On deletion wait for the central Machine to disappear before deleting its disks. Verify removal of the bootstrap tag and the digest from the Volume source. Wait for storage cleanup. Use Kubernetes UID preconditions so that a replacement is safe even if a read races a delete.

## Disk identity during provisioning

The driver records the Central UID of each created or reused Volume for the current attempt. It reads both disks again after preparing user data and before the final network check and Machine request. The UID, owner and effective disk spec must still match. This covers class, size, pool selector, access mode and image source including the pull Secret. An empty selector allows any compatible pool and the default mode is SingleWriter. An unrelated status update is safe. A terminating or missing disk, changed identity or foreign holder stops the attempt. MCM can still discover the remaining owned disks through its orphan list.

[MCM checks status before creating or adopting a VM](https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine.go#L400-L428). When the seed Machine has no provider ID and is not being deleted, `GetMachineStatus` uses the same read-only adoption checks as a direct `CreateMachine` retry. The driver verifies that both disks exist and that any holder matches the existing Central Machine’s name and UID. It confirms the original VM again before reporting success. It will not recreate missing disks beneath that VM, republish credentials or start another VM if the first disappears mid-check. Established and deleting Machines remain discoverable for cleanup if a disk disappears.

Reserve worker names and disk names for the provider. A [Machine volume reference](https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/api/compute/v1alpha1/machine_types.go#L109-L122) carries a name. Central [resolves the name](https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/internal/controllers/instance/delegation.go#L406-L425) before recording the Volume UID and epoch. The provider cannot prevent name reuse after its final read or prove that a same-label disk survived between independent attempts. [Expected UID support in Central](https://github.com/ectobase/machine-controller-manager-provider-ectobase/issues/10) would allow the tenant to constrain that lookup.

## Deletion during scale-down

[MCM records a failed delete operation](https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine_util.go#L1859-L1894) even for a request it will retry. [Gardener checks failed Machines](https://github.com/gardener/gardener/blob/v1.156.1/extensions/pkg/controller/worker/genericactuator/actuator_reconcile.go#L427-L441) before accepting a scaled-down pool. Returning a retry immediately after Central accepts a DELETE can therefore interrupt hibernation.

Each `DeleteMachine` call gives the VM, registry cleanup and both disks a shared two-minute budget, shortened by caller cancellation. The driver polls once per second while a finalizer or disk holder remains. It checks the owner on each read and sends UID and resource version preconditions on each DELETE. It may retry a conflict after observing a new resource version on the same owned object. A changed identity stops the attempt. After an accepted DELETE it waits for absence. A stall returns a retryable error to MCM, leaving Central in charge of release and fencing.

Before requesting VM deletion the driver reads both disks. A failed disk read, a foreign disk or an incompatible bootstrap source can hold up VM deletion. Correct the tenant permissions or repository first. The driver checks the disks again after VM release. It keeps the first validated image reference in memory for that call so it can also remove the manifest by digest if the tag expires and the bootstrap Volume disappears. A later call cannot recover a digest if both the tag and disk are already gone. Before removing the manifest and before every disk DELETE, including conflict retries, it checks that the original VM is gone and that a replacement does not name either disk. A replacement can reference a disk before Central records a holder. Each check also confirms that previously released disks are still absent. The driver repeats these checks before returning success.

### Retrying a failed deletion

[MCM can save a provider response even on error](https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine_util.go#L1849-L1919). The driver returns a versioned record in `LastKnownState` once it has observed a resource or its absence. The record binds the provider ID and Shoot ID to the Central identities of the Machine, root Volume and bootstrap Volume. It distinguishes a read that has yet to succeed from an object confirmed absent. It contains no credentials, user data or registry references.

On a retry carrying that record, a fresh driver can finish deleting the same objects at newer resource versions. A changed UID, an owned object that reappears after absence, a different owner identity or unreadable state stops cleanup. Restoring a seed Machine with a new seed UID works when it retains the original provider ID. When a different owner takes the VM name, the driver can release the original disks only after the new VM drops both references. Keep the provider version consistent during a deletion. An older driver can ignore the record.

This protection depends on MCM saving and returning the response. A process interruption, a status write conflict or [MCM suppressing a similar status update](https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine_util.go#L842-L887) can leave the next request without some or all observations. The [orphan collector](https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine_safety.go#L286-L304) and [stale Node cleanup](https://github.com/gardener/machine-controller-manager/blob/v0.63.1/pkg/util/provider/machinecontroller/machine.go#L453-L486) discard the response. Each such call still checks ownership, references, holders and delete preconditions. It cannot recognize a same-label replacement from before its first read.

Reserve the worker namespace and generated names for the provider. On a mismatch compare the seed provider ID, Shoot ID, live object UIDs and disk references with the original provisioning records. Keep finalizers and the saved state in place while investigating. These checks cannot make writes across different resources atomic. Central remains responsible for fencing and attachment safety.

## Why a second disk

The [Machine API](https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/api/compute/v1alpha1/machine_types.go) has no guest bootstrap field. An extra disk uses the existing [OCI disk import contract](https://github.com/ectobase/ectobase/blob/759b039112afe90748dec180d66cbb2c706c6c1f/docs/providers/disk-artifact.md). Use an OpenStack configuration drive with label `config-2` because the hypervisor can already expose an empty `cidata` device. The guest must read the configuration drive and use the supplied node name.

The registry and both volumes are in the credential trust domain. Use a private repository dedicated to this Shoot, narrow push and pull permissions, TLS and short retention. Native support for a Secret reference on the central Machine would remove the registry dependency.

## Review criteria

- Exercise the public driver against central clients. Cover retries, name reuse, expired credentials, partial creation, orphan discovery, finalizers and deletion of an already absent Machine.
- Read a generated disk independently and check its contents. Check the registry artifact against the Ectobase import contract.
- Verify that a MachineClass generated by the companion extension is accepted by the driver.
- Exercise the built binary, container and GitHub workflow. A real guest boot and Shoot join need a routed network and suitable infrastructure.
