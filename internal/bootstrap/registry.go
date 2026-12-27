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
	"github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"oras.land/oras-go/v2/content"
	"oras.land/oras-go/v2/errdef"
	"oras.land/oras-go/v2/registry/remote"
	"oras.land/oras-go/v2/registry/remote/auth"
	"oras.land/oras-go/v2/registry/remote/errcode"
)

type Store struct {
	cluster         string
	repo, anonymous *remote.Repository
}

func NewStore(repository, username, password, cluster string, client *http.Client) (*Store, error) {
	r, err := remote.NewRepository(repository)
	if err != nil || r.Reference.Reference != "" || username == "" || password == "" || cluster == "" {
		return nil, fmt.Errorf("require a bootstrap repository without tag or digest and credentials")
	}
	r.Client = &auth.Client{Client: client, Cache: auth.NewCache(), Credential: auth.StaticCredential(r.Reference.Host(), auth.Credential{Username: username, Password: password})}
	anonymous := &remote.Repository{Reference: r.Reference, Client: &auth.Client{Client: client, Cache: auth.NewCache()}}
	return &Store{cluster: cluster, repo: r, anonymous: anonymous}, nil
}

// Publish returns an immutable source reference that a central Volume can import.
func (s *Store) Publish(ctx context.Context, name, uid string, data []byte) (string, error) {
	// A successful anonymous lookup, including an ordinary missing-tag
	// response, means this repository might expose the bootstrap token.
	_, err := s.anonymous.Resolve(ctx, "mcm-"+uid)
	var denied *errcode.ErrorResponse
	if !errors.Is(err, auth.ErrBasicCredentialNotFound) && (!errors.As(err, &denied) || (denied.StatusCode != http.StatusUnauthorized && denied.StatusCode != http.StatusForbidden)) {
		return "", errors.New("cannot establish that bootstrap repository denies anonymous access")
	}
	old, err := s.lookup(ctx, name, uid)
	if err != nil {
		return "", err
	}
	if old != nil {
		return s.repo.Reference.String() + "@" + old.Digest.String(), nil
	}
	disk, err := Disk(name, uid, data)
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
		Annotations: map[string]string{ocidisk.AnnotationVirtualSize: strconv.Itoa(len(disk)), ownerName: name, ownerUID: uid, ownerCluster: s.cluster},
	})
	if err != nil {
		return "", err
	}
	desc := content.NewDescriptorFromBytes(oci.MediaTypeImageManifest, manifest)
	if err := s.repo.PushReference(ctx, desc, bytes.NewReader(manifest), "mcm-"+uid); err != nil {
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
func (s *Store) lookup(ctx context.Context, name, uid string) (*oci.Descriptor, error) {
	desc, reader, err := s.repo.FetchReference(ctx, "mcm-"+uid)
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
	if json.Unmarshal(raw, &manifest) != nil || manifest.ArtifactType != ocidisk.ArtifactType || manifest.Annotations[ownerName] != name || manifest.Annotations[ownerUID] != uid || manifest.Annotations[ownerCluster] != s.cluster {
		return nil, errors.New("bootstrap manifest ownership mismatch")
	}
	return &desc, nil
}

// Delete unlinks the machine's manifest by digest. Reclaiming unreferenced
// blobs requires the registry administrator's garbage collection policy.
func (s *Store) Delete(ctx context.Context, name, uid string) error {
	desc, err := s.lookup(ctx, name, uid)
	if err != nil || desc == nil {
		return err
	}
	if err := s.repo.Delete(ctx, *desc); !errors.Is(err, errdef.ErrNotFound) {
		return err
	}
	return nil
}
