// SPDX-License-Identifier: Apache-2.0

// Package bootstrap delivers Gardener user data on an OpenStack configuration drive.
package bootstrap

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"github.com/diskfs/go-diskfs/backend/file"
	"github.com/diskfs/go-diskfs/filesystem/iso9660"
)

// Disk builds a raw ISO with the layout used by cloud-init's ConfigDrive datasource.
// Keep the staging area private. The sidecar mounts a memory-backed /tmp.
func Disk(name, uid string, data []byte) ([]byte, error) {
	dir, err := os.MkdirTemp("", "configdrive-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	root := filepath.Join(dir, "root")
	latest := filepath.Join(root, "openstack", "latest")
	if err := os.MkdirAll(latest, 0700); err != nil {
		return nil, err
	}
	metadata, err := json.Marshal(struct {
		UUID     string `json:"uuid"`
		Hostname string `json:"hostname"`
		Name     string `json:"name"`
	}{uid, name, name})
	if err != nil {
		return nil, err
	}
	for key, contents := range map[string][]byte{"user_data": data, "meta_data.json": metadata} {
		if err := os.WriteFile(filepath.Join(latest, key), contents, 0600); err != nil {
			return nil, err
		}
	}
	disk, err := os.CreateTemp(dir, "config-*.iso")
	if err != nil {
		return nil, err
	}
	defer disk.Close()
	fs, err := iso9660.Create(file.New(disk, false), 0, 0, 0, root)
	if err != nil {
		return nil, err
	}
	if err := fs.Finalize(iso9660.FinalizeOptions{RockRidge: true, VolumeIdentifier: fmt.Sprintf("%-32s", "config-2")}); err != nil {
		return nil, err
	}
	return os.ReadFile(disk.Name())
}
