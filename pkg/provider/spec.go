// SPDX-License-Identifier: Apache-2.0

// Package provider defines the shared MachineClass and node identity contract.
package provider

import (
	"errors"
	"fmt"

	"github.com/ectobase/ectobase/pkg/ociref"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	Type         = "ectobase"
	ClusterLabel = "gardener.ectobase.dev/cluster"
	MachineLabel = "gardener.ectobase.dev/machine"
	UIDLabel     = "gardener.ectobase.dev/machine-uid"
	RegionLabel  = "gardener.ectobase.dev/region"
	ZoneLabel    = "gardener.ectobase.dev/zone"
)

// Spec is the non-secret providerSpec of a seed MachineClass.
type Spec struct {
	ClusterID       string            `json:"clusterID"`
	MachineClass    string            `json:"machineClass"`
	VolumeClass     string            `json:"volumeClass"`
	RootSize        resource.Quantity `json:"rootSize"`
	Image           string            `json:"image"`
	ImagePullSecret string            `json:"imagePullSecret,omitempty"`
	Network         string            `json:"network"`
	NetworkUID      string            `json:"networkUID"`
	NetworkClass    string            `json:"networkClass"`
	Region          string            `json:"region"`
	Zone            string            `json:"zone"`
	CellSelector    map[string]string `json:"cellSelector,omitempty"`
}

func ID(namespace, name, uid string) string {
	return fmt.Sprintf("ectobase://%s/%s/%s", namespace, name, uid)
}

func (s Spec) Validate() error {
	for key, value := range map[string]string{"machineClass": s.MachineClass, "volumeClass": s.VolumeClass, "networkClass": s.NetworkClass, "network": s.Network} {
		if len(validation.IsDNS1123Label(value)) > 0 {
			return fmt.Errorf("%s must be a DNS label", key)
		}
	}
	for key, value := range map[string]string{"networkUID": s.NetworkUID, "clusterID": s.ClusterID, "zone": s.Zone, "region": s.Region} {
		if value == "" || len(validation.IsValidLabelValue(value)) > 0 {
			return fmt.Errorf("%s must be a non-empty label value", key)
		}
	}
	for k, v := range s.CellSelector {
		if (k == "topology.kubernetes.io/zone" && v != s.Zone) || (k == "topology.kubernetes.io/region" && v != s.Region) {
			return errors.New("cell selector conflicts with node topology")
		}
		if len(validation.IsQualifiedName(k)) > 0 || len(validation.IsValidLabelValue(v)) > 0 {
			return errors.New("invalid cell selector")
		}
	}
	if _, err := ociref.Parse(s.Image); err != nil {
		return errors.New("require an OCI disk image with tag or digest")
	}
	if s.ImagePullSecret != "" && len(validation.IsDNS1123Subdomain(s.ImagePullSecret)) > 0 {
		return errors.New("invalid image pull secret name")
	}
	if s.RootSize.Sign() <= 0 {
		return errors.New("require a positive rootSize")
	}
	return nil
}
