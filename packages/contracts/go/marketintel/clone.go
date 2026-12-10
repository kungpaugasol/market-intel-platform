// Package marketintel holds shared helpers for the canonical protobuf contracts.
package marketintel

import "google.golang.org/protobuf/proto"

// Clone returns a deep copy of m using protobuf semantics. A nil input yields
// the zero value of the message type.
func Clone[M proto.Message](m M) M {
	if proto.Message(m) == nil {
		var zero M
		return zero
	}
	return proto.Clone(m).(M)
}
