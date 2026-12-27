// SPDX-License-Identifier: Apache-2.0

package driver

import (
	"crypto/tls"
	"errors"
	"net/http"
	"time"

	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/codes"
	"github.com/gardener/machine-controller-manager/pkg/util/provider/machinecodes/status"

	"github.com/christianhuening/machine-controller-manager-provider-ectobase/internal/bootstrap"
	"github.com/christianhuening/machine-controller-manager-provider-ectobase/pkg/provider"
)

func (d *Driver) repository(creds *provider.BootstrapCredentials, cluster string) (Bootstrap, error) {
	if d.store != nil {
		return d.store, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: creds.Roots}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = cfg
	transport.DisableKeepAlives = true
	client := &http.Client{Timeout: 45 * time.Second, Transport: transport, CheckRedirect: func(r *http.Request, via []*http.Request) error {
		if len(via) > 4 || r.URL.Scheme != "https" || r.URL.Host != via[0].URL.Host {
			return errors.New("bootstrap registry redirect refused")
		}
		return nil
	}}
	store, err := bootstrap.NewStore(creds.Repository, creds.Username, creds.Password, cluster, client)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, "invalid bootstrap repository configuration")
	}
	return store, nil
}
