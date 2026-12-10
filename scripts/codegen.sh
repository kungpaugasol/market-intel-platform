#!/usr/bin/env bash
# Generate Go + Python bindings for the canonical protobuf contracts.
#
# Uses the pinned toolchain in ./.tools when present (see `make tools`), falling
# back to whatever protoc/protoc-gen-go are on PATH. Generation fails loudly if a
# required tool is missing -- there is no silent skip.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PROTO_DIR="${ROOT}/packages/contracts/proto"
GEN_ROOT="${GEN_ROOT:-${ROOT}/packages/contracts/gen}"
TOOLS_DIR="${ROOT}/.tools"

PROTOC="${TOOLS_DIR}/protoc/bin/protoc"
if [ ! -x "${PROTOC}" ]; then
  PROTOC="$(command -v protoc || true)"
fi
PROTOC_GEN_GO="${TOOLS_DIR}/bin/protoc-gen-go"
if [ ! -x "${PROTOC_GEN_GO}" ]; then
  PROTOC_GEN_GO="$(command -v protoc-gen-go || true)"
fi

if [ -z "${PROTOC}" ]; then
  echo "error: protoc not found. Run 'make tools' to install the pinned toolchain." >&2
  exit 1
fi
if [ -z "${PROTOC_GEN_GO}" ]; then
  echo "error: protoc-gen-go not found. Run 'make tools' to install the pinned toolchain." >&2
  exit 1
fi

export PATH="$(dirname "${PROTOC_GEN_GO}"):${PATH}"

mapfile -t PROTOS < <(find "${PROTO_DIR}" -name '*.proto' | sort)
if [ "${#PROTOS[@]}" -eq 0 ]; then
  echo "error: no .proto files found under ${PROTO_DIR}" >&2
  exit 1
fi

PY_OUT="${GEN_ROOT}/python"
GO_OUT="${GEN_ROOT}/go"
mkdir -p "${PY_OUT}" "${GO_OUT}"

"${PROTOC}" -I "${PROTO_DIR}" --python_out="${PY_OUT}" --pyi_out="${PY_OUT}" "${PROTOS[@]}"
echo "python contracts -> ${PY_OUT}"

"${PROTOC}" -I "${PROTO_DIR}" \
  --plugin=protoc-gen-go="${PROTOC_GEN_GO}" \
  --go_out="${GO_OUT}" --go_opt=paths=source_relative \
  "${PROTOS[@]}"
echo "go contracts -> ${GO_OUT}"
