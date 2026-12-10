package marketintel

import (
	"testing"

	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestCloneProducesIndependentCopy(t *testing.T) {
	original := wrapperspb.String("hello")
	cloned := Clone(original)

	if cloned == original {
		t.Fatal("expected a distinct message instance")
	}
	if cloned.GetValue() != "hello" {
		t.Fatalf("unexpected cloned value %q", cloned.GetValue())
	}

	cloned.Value = "changed"
	if original.GetValue() != "hello" {
		t.Fatal("mutating the clone must not affect the original")
	}
}

func TestCloneNil(t *testing.T) {
	var original *wrapperspb.StringValue
	if Clone(original) != nil {
		t.Fatal("expected nil clone for nil input")
	}
}
