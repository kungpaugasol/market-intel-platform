#!/usr/bin/env bash
# Validate that all proto definitions parse and resolve without generating code.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROTO_DIR="${ROOT}/packages/contracts/proto"
TOOLS_DIR="${ROOT}/.tools"

PROTOC="${TOOLS_DIR}/protoc/bin/protoc"
if [ ! -x "${PROTOC}" ]; then
  PROTOC="$(command -v protoc || true)"
fi

if [ -z "${PROTOC}" ]; then
  echo "error: protoc not found. Run 'make tools' to install the pinned toolchain." >&2
  exit 1
fi

mapfile -t PROTOS < <(find "${PROTO_DIR}" -name '*.proto' | sort)
if [ "${#PROTOS[@]}" -eq 0 ]; then
  echo "error: no .proto files found under ${PROTO_DIR}" >&2
  exit 1
fi

"${PROTOC}" -I "${PROTO_DIR}" --descriptor_set_out=/dev/null "${PROTOS[@]}"
echo "proto definitions valid (${#PROTOS[@]} file(s))"
