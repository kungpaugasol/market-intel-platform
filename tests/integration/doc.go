// Package integration holds cross-package (Python + Go) integration tests.
//
// Python tests live in test_*.py and are selected with `-m integration`.
// Go tests use the `integration` build tag and run via
// `go test -tags integration ./tests/integration/...`.
package integration
