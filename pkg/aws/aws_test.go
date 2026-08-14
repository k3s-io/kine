package aws

import (
	"testing"
)

// Region prefers AWS_REGION over AWS_DEFAULT_REGION and reports empty when
// neither is set. IMDS is disabled here so the test stays a pure env-precedence
// check with no network access.
func TestRegion(t *testing.T) {
	tests := []struct {
		name       string
		region     string
		defaultReg string
		want       string
	}{
		{name: "neither set", want: ""},
		{name: "default only", defaultReg: "us-west-2", want: "us-west-2"},
		{name: "region wins", region: "us-east-1", defaultReg: "us-west-2", want: "us-east-1"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
			t.Setenv("AWS_REGION", tt.region)
			t.Setenv("AWS_DEFAULT_REGION", tt.defaultReg)
			if got := Region(); got != tt.want {
				t.Fatalf("Region() = %q, want %q", got, tt.want)
			}
		})
	}
}
