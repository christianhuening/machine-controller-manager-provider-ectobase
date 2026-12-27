// SPDX-License-Identifier: Apache-2.0

package provider

import (
	"crypto/sha256"
	"fmt"
)

// Identity links a central Machine, its Volumes and its bootstrap manifest.
// UID is the original seed Machine UID, preserved through migration.
type Identity struct{ Name, UID, ClusterID string }

func (i Identity) Owns(labels map[string]string) bool {
	return labels[MachineLabel] == i.Name && labels[ClusterLabel] == i.ClusterID && labels[UIDLabel] == i.UID
}

// A Machine name may already fill all 63 bytes of a Volume name. Include
// the incarnation to avoid reattaching a previous worker's disks.
func (i Identity) VolumeName(role string) string {
	key := sha256.Sum256([]byte(i.ClusterID + "/" + i.Name + "/" + i.UID))
	return fmt.Sprintf("%.32s-%x-%s", i.Name, key[:10], role)
}
