// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"encoding/json"

	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// MCM treats LastKnownState as an opaque string. Only store identities,
// never the Secret, the image reference or a copy of a Central object.
type releaseState struct {
	Version                  int
	ProviderID, ClusterID    string
	Machine, Root, Bootstrap releaseID
}

func (s releaseState) observed() bool {
	return s.Machine != (releaseID{}) || s.Root != (releaseID{}) || s.Bootstrap != (releaseID{})
}

func (s releaseState) encode() string {
	data, _ := json.Marshal(s) // Only strings, booleans and the version number.
	return string(data)
}

func (s *releaseState) decode(raw string) bool {
	// Require the complete record as written. Otherwise a lost field
	// could turn an absent object into one we have never checked.
	if json.Unmarshal([]byte(raw), s) != nil || s.encode() != raw {
		return false
	}
	if s.Version != 1 || s.ProviderID == "" || s.ClusterID == "" || !s.observed() {
		return false
	}
	for _, id := range []releaseID{s.Machine, s.Root, s.Bootstrap} {
		if id.Absent && id.UID != "" {
			return false
		}
	}
	return true
}

// A zero value means the read has not succeeded yet. Once absent,
// a resource with this name must never be picked up on a retry.
type releaseID struct {
	UID    types.UID
	Absent bool
}

func (id *releaseID) gone() {
	*id = releaseID{Absent: true}
}

func (id *releaseID) observe(obj metav1.Object) error {
	if id.Absent || obj.GetUID() == "" || id.UID != "" && id.UID != obj.GetUID() {
		return status.Error(codes.Aborted, "identity changed during release of "+obj.GetName())
	}
	id.UID = obj.GetUID()
	return nil
}
