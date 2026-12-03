// Package test provides test helpers for code that resolves AWS regions and
// credentials, shared by the aws package and the database drivers that use it.
package test

import (
	"path/filepath"
	"testing"
)

// CleanEnv makes region resolution and the minio-go credential chain
// deterministic for tests: it disables IMDS (so the chain never reaches the
// network), points the shared credentials file at a nonexistent path, and clears
// any AWS_* variables that could otherwise leak the developer's real credentials
// or region into the test. Individual tests then set only the variables they need.
func CleanEnv(t *testing.T) {
	t.Helper()
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	t.Setenv("AWS_CONFIG_FILE", missing)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", missing)
	for _, k := range []string{
		"AWS_ACCESS_KEY_ID", "AWS_ACCESS_KEY", "AWS_SECRET_ACCESS_KEY", "AWS_SECRET_KEY", "AWS_SESSION_TOKEN",
		"AWS_REGION", "AWS_DEFAULT_REGION", "AWS_PROFILE",
		"AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "AWS_CONTAINER_CREDENTIALS_FULL_URI",
	} {
		t.Setenv(k, "")
	}
}
