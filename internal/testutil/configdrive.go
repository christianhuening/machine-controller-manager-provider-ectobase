// SPDX-License-Identifier: Apache-2.0

// Package testutil inspects config drives with an independent ISO reader.
package testutil

import (
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func ReadDrive(t *testing.T, data []byte) (userData, metadata []byte) {
	t.Helper()
	dir := t.TempDir()
	iso := filepath.Join(dir, "disk.iso")
	if err := os.WriteFile(iso, data, 0600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "latest")
	if err := exec.CommandContext(t.Context(), "xorriso", "-osirrox", "on", "-indev", iso, "-extract", "/openstack/latest", target).Run(); err != nil {
		t.Fatalf("config drive readback: %v", err)
	}
	read := func(name string) []byte {
		t.Helper()
		contents, err := os.ReadFile(filepath.Join(target, name))
		if err != nil {
			t.Fatal(err)
		}
		return contents
	}
	return read("user_data"), read("meta_data.json")
}
