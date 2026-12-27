// SPDX-License-Identifier: Apache-2.0

package bootstrap_test

import (
	"bytes"
	"testing"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/internal/bootstrap"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/internal/testutil"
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
	payload, meta := testutil.ReadDrive(t, disk)
	if !bytes.Equal(payload, data) || string(meta) != `{"uuid":"original-uid","hostname":"worker-1","name":"worker-1"}` {
		t.Fatal("unexpected data on guest disk")
	}
}
