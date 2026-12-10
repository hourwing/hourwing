export GOCACHE := $(CURDIR)/.cache/go-build
export GOMODCACHE := $(CURDIR)/.cache/gomod
export GOPATH := $(CURDIR)/.cache/gopath
export TMPDIR := $(CURDIR)/.cache/tmp
export GOTOOLCHAIN := local

ifeq ($(shell uname -s),Darwin)
LINKFLAGS := -ldflags=-linkmode=external
endif

.PHONY: build test race vet quality cache
cache:
	mkdir -p .cache/go-build .cache/gomod .cache/gopath .cache/tmp bin
build: cache
	go build -buildvcs=false -trimpath $(LINKFLAGS) -o bin/ackcheck .
ifeq ($(shell uname -s),Darwin)
	codesign --force --sign - bin/ackcheck
endif
test: cache
	go test $(LINKFLAGS) ./...
race: cache
	go test -race $(LINKFLAGS) ./...
vet: cache
	go vet ./...
quality: build test race vet
