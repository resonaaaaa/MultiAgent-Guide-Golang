BINARY_DIR := bin
DIST_DIR := dist
LDFLAGS := -s -w

.PHONY: all build build-linux build-windows test test-race bench vet clean docker-up docker-down

all: vet test build

build:
	@mkdir -p $(BINARY_DIR)
	go build -trimpath -ldflags="$(LDFLAGS)" -o $(BINARY_DIR)/coordinator ./cmd/coordinator
	go build -trimpath -ldflags="$(LDFLAGS)" -o $(BINARY_DIR)/agent ./cmd/agent

build-linux:
	@mkdir -p $(DIST_DIR)/linux-amd64
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/linux-amd64/coordinator ./cmd/coordinator
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/linux-amd64/agent ./cmd/agent

build-windows:
	@mkdir -p $(DIST_DIR)/windows-amd64
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/windows-amd64/coordinator.exe ./cmd/coordinator
	CGO_ENABLED=0 GOOS=windows GOARCH=amd64 go build -trimpath -ldflags="$(LDFLAGS)" -o $(DIST_DIR)/windows-amd64/agent.exe ./cmd/agent

test:
	go test -count=1 ./...

test-race:
	go test -race -count=1 ./...

bench:
	go test -bench=. -benchmem ./test

vet:
	go vet ./...

clean:
	rm -rf $(BINARY_DIR) $(DIST_DIR)

docker-up:
	docker compose up --build

docker-down:
	docker compose down
