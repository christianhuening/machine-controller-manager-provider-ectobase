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
	store, err := bootstrap.NewStore(strings.TrimPrefix(srv.URL, "https://")+"/tenant/bootstrap", "writer", "password", "shoot-a", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	return store, ocidisk.Options{Auth: &ocidisk.Auth{Username: "writer", Password: "password"}, Client: srv.Client()}
}

func TestCentralCanImportBootstrap(t *testing.T) {
	store, opts := privateRegistry(t)
	ctx := t.Context()
	data := []byte("#cloud-config\n# test-token")
	ref, err := store.Publish(ctx, "worker-1", "original-uid", data)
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
	ref, err := store.Publish(ctx, "worker-1", "first", []byte("token A"))
	if err != nil {
		t.Fatal(err)
	}
	second, err := store.Publish(ctx, "worker-1", "first", []byte("token B"))
	if err != nil || ref != second {
		t.Fatalf("retry changed immutable reference: %q, %v", second, err)
	}
	if _, err := store.Publish(ctx, "worker-2", "first", []byte("different")); err == nil {
		t.Fatal("replaced another Machine's bootstrap")
	}
}

func TestCleanupRequiresOwnershipAndIsRepeatable(t *testing.T) {
	store, opts := privateRegistry(t)
	ctx := t.Context()
	ref, err := store.Publish(ctx, "worker-1", "first", []byte("token"))
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, "worker-2", "first"); err == nil {
		t.Fatal("deleted another Machine's payload")
	}
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := store.Delete(ctx, "worker-1", "first"); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err == nil {
		t.Fatal("bootstrap manifest remains accessible")
	}
}

func TestPublicRegistryDoesNotReceiveBootstrap(t *testing.T) {
	srv := httptest.NewTLSServer(registry.New(registry.Logger(log.New(io.Discard, "", 0))))
	defer srv.Close()
	store, err := bootstrap.NewStore(strings.TrimPrefix(srv.URL, "https://")+"/tenant/config", "writer", "password", "shoot-a", srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := store.Publish(t.Context(), "worker-1", "first", []byte("token")); err == nil {
		t.Fatal("registry allows anonymous reads")
	}
}

func TestSiblingShootCannotDeleteBootstrap(t *testing.T) {
	store, opts := privateRegistry(t)
	ctx := t.Context()
	ref, err := store.Publish(ctx, "worker", "uid", []byte("token"))
	if err != nil {
		t.Fatal(err)
	}
	other, err := bootstrap.NewStore(strings.Split(ref, "@")[0], "writer", "password", "shoot-b", opts.Client)
	if err != nil {
		t.Fatal(err)
	}
	if err := other.Delete(ctx, "worker", "uid"); err == nil {
		t.Fatal("cross-shoot deletion")
	}
	if _, err := ocidisk.Resolve(ctx, ref, "", opts); err != nil {
		t.Fatal(err)
	}
}
