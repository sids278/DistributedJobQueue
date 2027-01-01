# Go 1.21's internal linker omits LC_UUID, which recent macOS refuses to load.
# The external linker works around it; drop this once Go is upgraded.
LDFLAGS ?= -linkmode=external
REDIS_ADDR ?= localhost:6379

.PHONY: build test test-redis redis-up redis-down demo demo-serve

build:
	go build -ldflags=$(LDFLAGS) -o bin/jobqueue ./cmd/jobqueue

test:
	go test -ldflags=$(LDFLAGS) -race ./...

test-redis:
	REDIS_ADDR=$(REDIS_ADDR) go test -ldflags=$(LDFLAGS) -race -count=1 ./...

redis-up:
	docker compose up -d redis

redis-down:
	docker compose down

# wasm_exec.js moved from misc/wasm to lib/wasm in Go 1.24.
demo:
	GOOS=js GOARCH=wasm go build -ldflags="-s -w" -o web/demo.wasm ./cmd/demo
	cp "$$(find "$$(go env GOROOT)/misc/wasm" "$$(go env GOROOT)/lib/wasm" -name wasm_exec.js 2>/dev/null | head -1)" web/wasm_exec.js

demo-serve: demo
	python3 -m http.server 8080 --bind 127.0.0.1 --directory web
