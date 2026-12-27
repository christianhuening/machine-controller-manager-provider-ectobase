// SPDX-License-Identifier: Apache-2.0

package bootstrap_test

import (
	"bytes"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/google/go-containerregistry/pkg/registry"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/internal/bootstrap"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

func privateRegistry(t *testing.T) (*bootstrap.Store, ocidisk.Options) {
	t.Helper()
	backend := registry.New(registry.Logger(log.New(io.Discard, "", 0)))
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if u, p, ok := r.BasicAuth(); !ok || u != "writer" || p != "password" {
			w.Header().Set("WWW-Authenticate", `Basic realm="test"`)
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		backend.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	store, err := bootstrap.NewStore(strings.TrimPrefix(srv.URL, "https://")+"/tenant/bootstrap", "writer", "password", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	return store, ocidisk.Options{Auth: &ocidisk.Auth{Username: "writer", Password: "password"}, Client: srv.Client()}
}

func TestCentralCanImportBootstrap(t *testing.T) {
	store, opts := privateRegistry(t)
	ctx := t.Context()
	data := []byte("#cloud-config\n# test-token")
	ref, err := store.Publish(ctx, provider.Identity{Name: "worker-1", UID: "original-uid", ClusterID: "shoot-a"}, data)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ref, "/tenant/bootstrap@sha256:") {
		t.Fatalf("not pinned: %s", ref)
	}
	art, err := ocidisk.Resolve(ctx, ref, "", opts)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := art.Open(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	raw, err := io.ReadAll(reader)
	if err != nil || art.Format != ocidisk.FormatRaw || art.VirtualSize != int64(len(raw)) || !bytes.Contains(raw, data) {
		t.Fatalf("importing bootstrap disk: %v", err)
	}
}

func TestBootstrapKeepsTheOriginalDiskAcrossRetries(t *testing.T) {
	store, _ := privateRegistry(t)
	ctx := t.Context()
	ref, err := store.Publish(ctx, provider.Identity{Name: "worker-1", UID: "first", ClusterID: "shoot-a"}, []byte("token A"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Publish(ctx, provider.Identity{Name: "worker-1", UID: "first", ClusterID: "shoot-a"}, []byte("token B"))
	if err != nil || ref != second {
		t.Fatalf("retry changed immutable reference: %q, %v", second, err)
	}
	if _, err := store.Publish(ctx, provider.Identity{Name: "worker-2", UID: "first", ClusterID: "shoot-a"}, []byte("different")); err == nil {
		t.Fatal("replaced another Machine's bootstrap")
	}
}

func TestCleanupRequiresOwnershipAndIsRepeatable(t *testing.T) {
	store, opts := privateRegistry(t)
	ctx := t.Context()
	ref, err := store.Publish(ctx, provider.Identity{Name: "worker-1", UID: "first", ClusterID: "shoot-a"}, []byte("token"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, provider.Identity{Name: "worker-2", UID: "first", ClusterID: "shoot-a"}, ref); err == nil {
		t.Fatal("deleted another Machine's payload")
	}
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.Delete(ctx, provider.Identity{Name: "worker-1", UID: "first", ClusterID: "shoot-a"}, ref); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err == nil {
		t.Fatal("bootstrap manifest remains accessible")
	}
	repo, _, _ := strings.Cut(ref, "@")
	host, path, _ := strings.Cut(repo, "/")
	// The registry can keep serving a tag directly after losing the digest.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+host+"/v2/"+path+"/manifests/mcm-first", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("writer", "password")
	res, err := opts.Client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNotFound {
		t.Fatalf("bootstrap tag remains accessible: %d", res.StatusCode)
	}
}

func TestPublicRegistryDoesNotReceiveBootstrap(t *testing.T) {
	srv := httptest.NewTLSServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	defer srv.Close()
	store, err := bootstrap.NewStore(strings.TrimPrefix(srv.URL, "https://")+"/tenant/config", "writer", "password", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Publish(t.Context(), provider.Identity{Name: "worker-1", UID: "first", ClusterID: "shoot-a"}, []byte("token")); err == nil {
		t.Fatal("registry allows anonymous reads")
	}
}

func TestSiblingShootCannotDeleteBootstrap(t *testing.T) {
	store, opts := privateRegistry(t)
	ctx := t.Context()
	ref, err := store.Publish(ctx, provider.Identity{Name: "worker", UID: "uid", ClusterID: "shoot-a"}, []byte("token"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, provider.Identity{Name: "worker", UID: "uid", ClusterID: "shoot-b"}, ref); err == nil {
		t.Fatal("cross-shoot deletion")
	}
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err != nil {
		t.Fatal(err)
	}
}

func TestCleanupUsesVolumeSourceWhenTagDisappears(t *testing.T) {
	store, opts := privateRegistry(t)
	ctx := t.Context()
	ref, err := store.Publish(ctx, provider.Identity{Name: "worker-1", UID: "first", ClusterID: "shoot-a"}, []byte("token"))
	if err != nil {
		t.Fatal(err)
	}
	repo, _, _ := strings.Cut(ref, "@")
	host, path, _ := strings.Cut(repo, "/")
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, "https://"+host+"/v2/"+path+"/manifests/mcm-first", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.SetBasicAuth("writer", "password")
	res, err := opts.Client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err != nil {
		t.Fatalf("fixture lost digest: %v", err)
	}
	if err := store.Delete(ctx, provider.Identity{Name: "worker-1", UID: "first", ClusterID: "shoot-a"}, ref); err != nil {
		t.Fatal(err)
	}
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err == nil {
		t.Fatal("tag is gone but the Volume reference still works")
	}
}
