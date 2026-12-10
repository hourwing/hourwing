#!/usr/bin/env bash
# Downloads the pinned VictoriaMetrics single-node release (darwin-arm64, linux-amd64/arm64) into bench/.cache and
# verifies the tarball and binary sha256. Idempotent: does nothing if the binary is already there
# with the right checksum.
set -euo pipefail

VM_VERSION=v1.155.0
# Hashes from the release's *_checksums.txt; darwin-arm64 additionally verified by download here.
case "$(uname -s)-$(uname -m)" in
  Darwin-arm64)
    VM_PLATFORM=darwin-arm64
    VM_TARBALL_SHA256=d0d79e85f1d001530f63449847839bec056bc3d93b547c03005faf53a61d8c48
    VM_BINARY_SHA256=d5bb8869bfe53a3832e7f826a2090ce6c1832afc59d1ab1b66b2d22b13d9dfc6 ;;
  Linux-x86_64)
    VM_PLATFORM=linux-amd64
    VM_TARBALL_SHA256=7180e65913d55ab99c0be8f4a3ad17a0fafe5598a21ff6327fecba3190d7b176
    VM_BINARY_SHA256=aca3c49816db88c0e48012772fcf2a94eb66aaccd925b35d397b8b6f7f40fb43 ;;
  Linux-aarch64)
    VM_PLATFORM=linux-arm64
    VM_TARBALL_SHA256=c6af3f35c597e2cb45c9bbb7a7fc1638c6f1ec10a8198c2861aa14531bf439d7
    VM_BINARY_SHA256=5024a2a13237fbfbf7b276e60b7942cf0efb3bea5f53b5ca4b690e4d0719ca58 ;;
  *) echo "fetch-vm: unsupported platform $(uname -s)-$(uname -m)" >&2; exit 1 ;;
esac
VM_TARBALL=victoria-metrics-${VM_PLATFORM}-${VM_VERSION}.tar.gz
VM_URL=https://github.com/VictoriaMetrics/VictoriaMetrics/releases/download/${VM_VERSION}/${VM_TARBALL}

BENCH_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CACHE="$BENCH_ROOT/.cache"
BIN="$CACHE/victoria-metrics-prod"

sha256_of() { if command -v sha256sum >/dev/null; then sha256sum "$1"; else shasum -a 256 "$1"; fi | awk '{print $1}'; }

mkdir -p "$CACHE"
if [[ -x "$BIN" && "$(sha256_of "$BIN")" == "$VM_BINARY_SHA256" ]]; then
  echo "fetch-vm: $BIN already present, sha256 ok ($VM_BINARY_SHA256)"
  exit 0
fi

if [[ ! -f "$CACHE/$VM_TARBALL" || "$(sha256_of "$CACHE/$VM_TARBALL")" != "$VM_TARBALL_SHA256" ]]; then
  echo "fetch-vm: downloading $VM_URL"
  curl -fL --retry 3 -o "$CACHE/$VM_TARBALL.part" "$VM_URL"
  got="$(sha256_of "$CACHE/$VM_TARBALL.part")"
  if [[ "$got" != "$VM_TARBALL_SHA256" ]]; then
    rm -f "$CACHE/$VM_TARBALL.part"
    echo "fetch-vm: tarball sha256 mismatch: got $got, want $VM_TARBALL_SHA256" >&2
    exit 1
  fi
  mv "$CACHE/$VM_TARBALL.part" "$CACHE/$VM_TARBALL"
fi
echo "fetch-vm: tarball sha256 ok ($VM_TARBALL_SHA256)"

tar -xzf "$CACHE/$VM_TARBALL" -C "$CACHE" victoria-metrics-prod
chmod +x "$BIN"
got="$(sha256_of "$BIN")"
if [[ "$got" != "$VM_BINARY_SHA256" ]]; then
  echo "fetch-vm: binary sha256 mismatch: got $got, want $VM_BINARY_SHA256" >&2
  exit 1
fi
echo "fetch-vm: $BIN sha256 ok ($VM_BINARY_SHA256)"
"$BIN" -version
