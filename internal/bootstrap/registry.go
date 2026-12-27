// SPDX-License-Identifier: Apache-2.0

package bootstrap

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"

	"github.com/ectobase/ectobase/pkg/ocidisk"
	"github.com/ectobase/ectobase/pkg/ociref"
	"github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

type Store struct {
	repo, anonymous *remote.Repository
}

func NewStore(repository, username, password string, client *http.Client) (*Store, error) {
	r, err := remote.NewRepository(repository)
	if err != nil || r.Reference.Reference != "" || username == "" || password == "" {
		return nil, fmt.Errorf("require a bootstrap repository without tag or digest and credentials")
	}
	r.Client = &auth.Client{Client: client, Cache: auth.NewCache(), Credential: auth.StaticCredential(r.Reference.Host(), auth.Credential{Username: username, Password: password})}
	anonymous := &remote.Repository{Reference: r.Reference, Client: &auth.Client{Client: client, Cache: auth.NewCache()}}
	return &Store{repo: r, anonymous: anonymous}, nil
}

// Publish returns an immutable source reference that a central Volume can import.
func (s *Store) Publish(ctx context.Context, owner provider.Identity, data []byte) (string, error) {
	// A successful anonymous lookup, including an ordinary missing-tag
	// response, means this repository might expose the bootstrap token.
	_, err := s.anonymous.Resolve(ctx, "mcm-"+owner.UID)
	var denied *errcode.ErrorResponse
	if !errors.Is(err, auth.ErrBasicCredentialNotFound) && (!errors.As(err, &denied) || (denied.StatusCode != http.StatusUnauthorized && denied.StatusCode != http.StatusForbidden)) {
		return "", errors.New("cannot establish that bootstrap repository denies anonymous access")
	}
	old, err := s.lookup(ctx, owner, "mcm-"+owner.UID)
	if err != nil {
		return "", err
	}
	if old != nil {
		return s.repo.Reference.String() + "@" + old.Digest.String(), nil
	}
	disk, err := Disk(owner.Name, owner.UID, data)
	if err != nil {
		return "", err
	}
	layer := content.NewDescriptorFromBytes(ocidisk.MediaTypeRaw, disk)
	config := oci.DescriptorEmptyJSON
	if err := s.repo.Push(ctx, config, bytes.NewReader(config.Data)); err != nil {
		return "", err
	}
	if err := s.repo.Push(ctx, layer, bytes.NewReader(disk)); err != nil {
		return "", err
	}
	manifest, err := json.Marshal(oci.Manifest{
		Versioned: specs.Versioned{SchemaVersion: 2}, MediaType: oci.MediaTypeImageManifest,
		ArtifactType: ocidisk.ArtifactType, Config: config, Layers: []oci.Descriptor{layer},
		Annotations: map[string]string{ocidisk.AnnotationVirtualSize: strconv.Itoa(len(disk)), ownerName: owner.Name, ownerUID: owner.UID, ownerCluster: owner.ClusterID},
	})
	if err != nil {
		return "", err
	}
	desc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, manifest)
	if err := s.repo.PushReference(ctx, desc, bytes.NewReader(manifest), "mcm-"+owner.UID); err != nil {
		return "", err
	}
	return s.repo.Reference.String() + "@" + desc.Digest.String(), nil
}

const (
	ownerCluster = "gardener.ectobase.dev/cluster"
	ownerName    = "gardener.ectobase.dev/machine"
	ownerUID     = "gardener.ectobase.dev/uid"
)

// lookup verifies the manifest, not just the tag. A pre-existing tag must
// never cause us to adopt another guest's data.
func (s *Store) lookup(ctx context.Context, owner provider.Identity, reference string) (*oci.Descriptor, error) {
	desc, reader, err := s.repo.FetchReference(ctx, reference)
	if errors.Is(err, errdef.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	if desc.Size <= 0 || desc.Size > 64<<10 || desc.MediaType != oci.MediaTypeImageManifest {
		return nil, errors.New("invalid bootstrap manifest descriptor")
	}
	raw, err := content.ReadAll(reader, desc)
	if err != nil {
		return nil, err
	}
	var manifest oci.Manifest
	if json.Unmarshal(raw, &manifest) != nil || manifest.ArtifactType != ocidisk.ArtifactType || manifest.Annotations[ownerName] != owner.Name || manifest.Annotations[ownerUID] != owner.UID || manifest.Annotations[ownerCluster] != owner.ClusterID {
		return nil, errors.New("bootstrap manifest ownership mismatch")
	}
	return &desc, nil
}

// Delete removes the owned manifest and checks both ways to fetch it.
// Reclaiming unreferenced blobs requires the registry's garbage collection.
func (s *Store) Delete(ctx context.Context, owner provider.Identity, source string) error {
	desc, err := s.lookup(ctx, owner, "mcm-"+owner.UID)
	if err != nil {
		return err
	}
	// An expired or deleted tag does not imply the immutable import is gone.
	if source != "" {
		ref, err := ociref.Parse(source)
		if err != nil || ociref.Digest(ref) == "" || source != s.repo.Reference.String()+"@"+ociref.Digest(ref) {
			return errors.New("invalid bootstrap reference")
		}
		if desc == nil {
			desc, err = s.lookup(ctx, owner, ociref.Digest(ref))
			if err != nil {
				return err
			}
		}
		if desc != nil && desc.Digest.String() != ociref.Digest(ref) {
			return errors.New("bootstrap tag differs from Volume")
		}
	}
	if desc == nil {
		return nil
	}
	if err := s.repo.Delete(ctx, *desc); err != nil && !errors.Is(err, errdef.ErrNotFound) {
		return err
	}
	if _, err := s.repo.Resolve(ctx, desc.Digest.String()); !errors.Is(err, errdef.ErrNotFound) {
		return errors.New("cannot confirm bootstrap digest removal")
	}
	// Some registries keep serving the tag separately. Verify ownership and
	// digest again before unlinking it. Use a dedicated single-writer repo.
	tagged, err := s.lookup(ctx, owner, "mcm-"+owner.UID)
	if err != nil || tagged == nil {
		return err
	}
	if tagged.Digest != desc.Digest {
		return errors.New("bootstrap tag changed during cleanup")
	}
	if err := s.deleteTag(ctx, owner.UID, *desc); err != nil {
		return err
	}
	if tagged, err := s.lookup(ctx, owner, "mcm-"+owner.UID); err != nil || tagged != nil {
		return errors.New("cannot confirm bootstrap tag removal")
	}
	return nil
}

// ORAS Delete addresses a manifest by digest only.
func (s *Store) deleteTag(ctx context.Context, uid string, desc oci.Descriptor) error {
	ref := s.repo.Reference
	ctx = auth.AppendRepositoryScope(ctx, ref, auth.ActionDelete)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, "https://"+ref.Host()+"/v2/"+ref.Repository+"/manifests/mcm-"+uid, nil)
	if err != nil {
		return err
	}
	req.Header.Set("If-Match", strconv.Quote(desc.Digest.String()))
	resp, err := s.repo.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusNoContent {
		return errors.New("cannot remove bootstrap tag")
	}
	return nil
}
