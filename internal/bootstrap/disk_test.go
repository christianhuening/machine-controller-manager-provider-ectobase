// SPDX-License-Identifier: Apache-2.0

package bootstrap_test

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/internal/bootstrap"
)

func TestGuestCanReadConfigDrive(t *testing.T) {
	data := []byte("#cloud-config\nwrite_files: []\n")
	disk, err := bootstrap.Disk("worker-1", "original-uid", data)
	if err != nil {
		t.Fatal(err)
	}
	if len(disk)%2048 != 0 || !bytes.Equal(bytes.TrimSpace(disk[16*2048+40:16*2048+72]), []byte("config-2")) {
		t.Fatalf("missing config-2 volume label or truncated ISO %d %q", len(disk), disk[16*2048+40:16*2048+72])
	}
	dir := t.TempDir()
	iso := filepath.Join(dir, "disk.iso")
	if err := os.WriteFile(iso, disk, 0600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(dir, "latest")
	if out, err := exec.Command("xorriso", "-osirrox", "on", "-indev", iso, "-extract", "/openstack/latest", target).CombinedOutput(); err != nil {
		t.Fatalf("guest readback: %v\n%s", err, out)
	}
	for file, want := range map[string]string{"user_data": string(data), "meta_data.json": `{"uuid":"original-uid","hostname":"worker-1","name":"worker-1"}`} {
		got, err := os.ReadFile(filepath.Join(target, file))
		if err != nil || string(got) != want {
			t.Errorf("%s contents differ, read error %v", file, err)
		}
	}
}
