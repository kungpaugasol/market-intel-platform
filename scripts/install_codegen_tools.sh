#!/usr/bin/env bash
# Install the pinned protoc + protoc-gen-go toolchain into ./.tools.
#
# Versions are pinned so that `make proto` is deterministic across machines and
# CI. Bump both versions together and regenerate the committed bindings.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
TOOLS_DIR="${ROOT}/.tools"

PROTOC_VERSION="36.1"
PROTOC_GEN_GO_VERSION="v1.36.12"

uname_s="$(uname -s)"
uname_m="$(uname -m)"
case "${uname_s}:${uname_m}" in
  Linux:x86_64) PLATFORM="linux-x86_64" ;;
  Linux:aarch64 | Linux:arm64) PLATFORM="linux-aarch64" ;;
  Darwin:x86_64) PLATFORM="osx-x86_64" ;;
  Darwin:arm64) PLATFORM="osx-aarch_64" ;;
  *)
    echo "error: unsupported platform ${uname_s}:${uname_m}" >&2
    exit 1
    ;;
esac

mkdir -p "${TOOLS_DIR}/bin"

if [ ! -x "${TOOLS_DIR}/protoc/bin/protoc" ]; then
  url="https://github.com/protocolbuffers/protobuf/releases/download/v${PROTOC_VERSION}/protoc-${PROTOC_VERSION}-${PLATFORM}.zip"
  tmp="$(mktemp -d)"
  echo "downloading ${url}"
  curl -fsSL "${url}" -o "${tmp}/protoc.zip"
  mkdir -p "${TOOLS_DIR}/protoc"
  unzip -q -o "${tmp}/protoc.zip" -d "${TOOLS_DIR}/protoc"
  rm -rf "${tmp}"
fi

echo "installing protoc-gen-go ${PROTOC_GEN_GO_VERSION}"
GOBIN="${TOOLS_DIR}/bin" go install \
  "google.golang.org/protobuf/cmd/protoc-gen-go@${PROTOC_GEN_GO_VERSION}"

echo "protoc:        $("${TOOLS_DIR}/protoc/bin/protoc" --version)"
echo "protoc-gen-go: $("${TOOLS_DIR}/bin/protoc-gen-go" --version)"
echo "toolchain installed under ${TOOLS_DIR}"
