SHELL := /bin/bash
.DEFAULT_GOAL := check

PY_PACKAGES := \
	packages/contracts/src/market_intel_contracts \
	packages/codec/src/market_intel_codec \
	packages/compute/src/market_intel_compute \
	packages/ingestion/src/market_intel_ingestion \
	packages/serving/src/market_intel_serving \
	benchmarks
PY_PATHS := \
	packages/contracts/src packages/contracts/tests \
	packages/codec/src packages/codec/tests \
	packages/compute/src packages/compute/tests \
	packages/ingestion/src packages/ingestion/tests \
	packages/serving/src packages/serving/tests \
	tests benchmarks apps/batch-job apps/compute-service
GO_FILES_CMD := find packages apps tests -name '*.go' -not -path '*/vendor/*'
# Explicit package roots: never traverse legacy/archived source trees.
GO_PACKAGES := ./packages/... ./apps/... ./tests/...

.PHONY: check test fmt fmt-check lint typecheck bench bench-quick bench-update e2e proto proto-check proto-validate tools

check: fmt-check lint typecheck test proto-validate
	@echo "check: all gates passed (through Stage 4 benchmarks)"

fmt:
	uv run ruff format $(PY_PATHS)
	@files="$$($(GO_FILES_CMD))"; if [ -n "$$files" ]; then gofmt -w $$files; fi

fmt-check:
	uv run ruff format --check $(PY_PATHS)
	@files="$$($(GO_FILES_CMD))"; if [ -n "$$files" ]; then out="$$(gofmt -l $$files)"; if [ -n "$$out" ]; then echo "gofmt required for:"; echo "$$out"; exit 1; fi; fi

lint:
	uv run ruff check $(PY_PATHS)
	go vet $(GO_PACKAGES)

typecheck:
	uv run mypy $(PY_PACKAGES)

test:
	uv run pytest -m "not integration"
	go test $(GO_PACKAGES)

e2e:
	uv run pytest -q -m integration tests/integration
	go test -tags integration ./tests/integration/...

tools:
	bash scripts/install_codegen_tools.sh

proto:
	bash scripts/codegen.sh

proto-check:
	python3 scripts/proto_drift_check.py

proto-validate:
	bash scripts/proto_validate.sh

bench:
	PYTHONHASHSEED=0 uv run python -m benchmarks.run --profile standard \
		--baseline benchmarks/baseline.json

bench-quick:
	PYTHONHASHSEED=0 uv run python -m benchmarks.run --profile quick --no-output

bench-update:
	PYTHONHASHSEED=0 uv run python -m benchmarks.run --profile standard \
		--update-baseline benchmarks/baseline.json --no-output
