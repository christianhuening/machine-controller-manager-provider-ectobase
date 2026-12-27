// SPDX-License-Identifier: Apache-2.0

package provider

import (
	"crypto/x509"
	"errors"
	"net/url"
	"strings"
	"time"

	"github.com/ectobase/ectobase/pkg/ociref"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/rest"
)

// Central constructs a TLS client from data only. Do not load a tenant-supplied
// kubeconfig, which could name files or programs on the seed.
func Central(secret *corev1.Secret) (*rest.Config, string, error) {
	if secret == nil {
		return nil, "", errors.New("missing credentials Secret")
	}
	data := secret.Data
	ns := string(data["namespace"])
	endpoint, err := url.Parse(string(data["endpoint"]))
	if err != nil || endpoint.Scheme != "https" || endpoint.Hostname() == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" || (endpoint.Path != "" && endpoint.Path != "/") {
		return nil, "", errors.New("endpoint must be a central HTTPS origin")
	}
	if len(validation.IsDNS1123Label(ns)) > 0 || strings.TrimSpace(string(data["token"])) == "" {
		return nil, "", errors.New("require a tenant namespace and bearer token")
	}
	ca := data["caBundle"]
	if len(ca) > 0 && !x509.NewCertPool().AppendCertsFromPEM(ca) {
		return nil, "", errors.New("invalid central caBundle")
	}
	return &rest.Config{Host: endpoint.String(), BearerToken: string(data["token"]), TLSClientConfig: rest.TLSClientConfig{CAData: ca}, Timeout: 30 * time.Second}, ns, nil
}

func ValidateBootstrap(secret *corev1.Secret) error {
	if secret == nil {
		return errors.New("missing bootstrap credentials")
	}
	data := secret.Data
	repo := string(data["bootstrapRepository"])
	ref, err := ociref.Parse(repo + ":test")
	if err != nil || ref.String() != repo+":test" || len(data["bootstrapUsername"]) == 0 || len(data["bootstrapPassword"]) == 0 {
		return errors.New("require a fully qualified bootstrapRepository and bootstrapUsername and bootstrapPassword")
	}
	if len(validation.IsDNS1123Subdomain(string(data["bootstrapPullSecret"]))) != 0 {
		return errors.New("require a bootstrapPullSecret in the tenant namespace")
	}
	if ca := data["bootstrapCA"]; len(ca) > 0 && !x509.NewCertPool().AppendCertsFromPEM(ca) {
		return errors.New("invalid bootstrapCA")
	}
	return nil
}
