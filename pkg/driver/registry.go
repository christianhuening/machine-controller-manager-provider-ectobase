// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net/http"
	"time"

	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"
	v1 "k8s.io/api/core/v1"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/internal/bootstrap"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

func (d *Driver) repository(secret *v1.Secret) (Bootstrap, error) {
	if err := provider.ValidateBootstrap(secret); err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if d.store != nil {
		return d.store, nil
	}
	data := secret.Data
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if ca := data["bootstrapCA"]; len(ca) > 0 {
		cfg.RootCAs = x509.NewCertPool()
		cfg.RootCAs.AppendCertsFromPEM(ca)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = cfg
	transport.DisableKeepAlives = true
	client := &http.Client{Timeout: 45 * time.Second, Transport: transport, CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if len(via) > 4 || r.URL.Scheme != "https" || r.URL.Host != via[0].URL.Host {
			return errors.New("bootstrap registry redirect refused")
		}
		return nil
	}}
	store, err := bootstrap.NewStore(string(data["bootstrapRepository"]), string(data["bootstrapUsername"]), string(data["bootstrapPassword"]), client)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid bootstrap repository configuration")
	}
	return store, nil
}
