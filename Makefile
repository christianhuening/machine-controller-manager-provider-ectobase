BINARY := machine-controller-manager-provider-ectobase
IMAGE ?= ghcr.io/christianhuening/machine-controller-manager-provider-ectobase:dev

.PHONY: build test check simulator image
build:
	CGO_ENABLED=0 go build -trimpath -ldflags="-s -w" -o bin/$(BINARY) ./cmd/$(BINARY)

test:
	go test -race ./...

check:
	test -z "$$(gofmt -l cmd pkg internal)" || { gofmt -l cmd pkg internal; exit 1; }
	go mod tidy -diff
	go vet ./...
	$(MAKE) test build
	bin/$(BINARY) --help 2>&1 | grep -q -- '--target-kubeconfig'

simulator: build
	test -x "$$ECTOBASE_SIM_BINARY"
	test -x "$$ECTOBASE_SIM_KUBERNETES_BINARIES/kube-controller-manager"
	ECTOBASE_TEST_DRIVER="$(abspath bin/$(BINARY))" \
	MCM_DIR="$$(go list -m -f '{{.Dir}}' github.com/gardener/machine-controller-manager)" \
	EVPN_DIR="$$(go list -m -f '{{.Dir}}' github.com/ectobase/ectobase-provider-evpn)" \
	go test -timeout=8m -count=1 -v -run '^TestCentralSimulator$$' ./pkg/driver

image:
	docker build -t $(IMAGE) .
	docker run --rm $(IMAGE) --help
