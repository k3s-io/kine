package pgsql

import (
	"crypto/tls"
	"testing"

	"github.com/jackc/pgx/v5"
	awstest "github.com/k3s-io/kine/pkg/aws/test"
)

// awsIAMConnOptions is only ever called by prepareConfig once it has already
// established that the DSN carries no password, so these tests exercise its
// remaining job: turn the shared decision made by aws.RDSIAMTokenGenerator into
// pgx connection options, refusing configurations where the token would be
// leaked or rejected. The decision itself is covered in the aws package.

const rdsDSN = "postgres://user@mydb.abc123.us-east-1.rds.amazonaws.com:5432/db"

func mustParseConfig(t *testing.T, dsn string) *pgx.ConnConfig {
	t.Helper()
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("failed to parse dsn %q: %v", dsn, err)
	}
	return config
}

func awsCredentialEnv(t *testing.T) {
	t.Helper()
	awstest.CleanEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
}

// In a non-AWS environment no region resolves, so AWS must be skipped entirely,
// leaving normal passwordless auth in place.
func TestAWSIAMConnOptions_NoAWSConfig_SkipsAWS(t *testing.T) {
	awstest.CleanEnv(t)

	if opts := awsIAMConnOptions(mustParseConfig(t, rdsDSN+"?sslmode=require")); opts != nil {
		t.Fatalf("expected nil opts when AWS config cannot be loaded, got %d option(s)", len(opts))
	}
}

// Credentials and a region both resolve and the connection is TLS-only to a
// single host: RDS IAM is engaged via exactly one BeforeConnect option.
func TestAWSIAMConnOptions_CredentialsAndRegion_ReturnsOption(t *testing.T) {
	awsCredentialEnv(t)

	if opts := awsIAMConnOptions(mustParseConfig(t, rdsDSN+"?sslmode=require")); len(opts) != 1 {
		t.Fatalf("expected exactly one conn option, got %d", len(opts))
	}
}

// pgx reuses the password for every fallback, so IAM must be refused whenever
// an attempt could be plaintext or target a host the token is not signed for,
// and when a client certificate is the intended auth method.
func TestAWSIAMConnOptions_Unsupported_SkipsAWS(t *testing.T) {
	clientCert := func(c *pgx.ConnConfig) { c.TLSConfig.Certificates = []tls.Certificate{{}} }
	tests := []struct {
		name   string
		dsn    string
		modify func(*pgx.ConnConfig)
	}{
		{name: "sslmode=disable", dsn: rdsDSN + "?sslmode=disable"},
		{name: "sslmode=prefer", dsn: rdsDSN + "?sslmode=prefer"},
		{name: "sslmode=allow", dsn: rdsDSN + "?sslmode=allow"},
		{name: "multiple hosts", dsn: "postgres://user@primary.rds.amazonaws.com,replica.rds.amazonaws.com/db?sslmode=require"},
		{name: "client certificate", dsn: rdsDSN + "?sslmode=require", modify: clientCert},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			awsCredentialEnv(t)
			config := mustParseConfig(t, tt.dsn)
			if tt.modify != nil {
				tt.modify(config)
			}
			if opts := awsIAMConnOptions(config); opts != nil {
				t.Fatalf("expected nil opts, got %d option(s)", len(opts))
			}
		})
	}
}
