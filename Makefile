BINARY := machine-controller-manager-provider-ectobase
IMAGE ?= ghcr.io/christianhuening/machine-controller-manager-provider-ectobase:dev

.PHONY: build test check image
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

image:
	docker build -t $(IMAGE) .
	docker run --rm $(IMAGE) --help
