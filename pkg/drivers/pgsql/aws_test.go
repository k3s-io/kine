package pgsql

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"
	awstest "github.com/k3s-io/kine/pkg/aws/test"
)

// awsIAMConnOptions is only ever called by prepareConfig once it has already
// established that the DSN carries no password, so these tests exercise its
// remaining job: turn the shared decision made by aws.RDSIAMTokenGenerator into
// pgx connection options. The decision itself is covered in the aws package.

func mustParseConfig(t *testing.T, dsn string) *pgx.ConnConfig {
	t.Helper()
	config, err := pgx.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("failed to parse dsn %q: %v", dsn, err)
	}
	return config
}

// In a non-AWS environment no region resolves, so the function must skip AWS
// entirely rather than error — leaving normal passwordless auth in place.
func TestAWSIAMConnOptions_NoAWSConfig_SkipsAWS(t *testing.T) {
	awstest.CleanEnv(t)

	config := mustParseConfig(t, "postgres://user@mydb.abc123.us-east-1.rds.amazonaws.com:5432/db")
	opts, err := awsIAMConnOptions(context.Background(), config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if opts != nil {
		t.Fatalf("expected nil opts when AWS config cannot be loaded, got %d option(s)", len(opts))
	}
}

// A local database is never an RDS instance, so the host from the DSN must be
// passed through to the shared decision and AWS skipped, even in an AWS
// environment with credentials available.
func TestAWSIAMConnOptions_LocalHost_SkipsAWS(t *testing.T) {
	awstest.CleanEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")

	config := mustParseConfig(t, "postgres://user@localhost:5432/db")
	opts, err := awsIAMConnOptions(context.Background(), config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if opts != nil {
		t.Fatalf("expected nil opts for a local host, got %d option(s)", len(opts))
	}
}

// A region resolves (so we are in an AWS environment) but no credentials do:
// RDS IAM is intended, so a failure to load credentials must be a hard error
// rather than a silent fall back to passwordless auth.
func TestAWSIAMConnOptions_RegionButNoCredentials_Errors(t *testing.T) {
	awstest.CleanEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	config := mustParseConfig(t, "postgres://user@mydb.abc123.us-east-1.rds.amazonaws.com:5432/db")
	opts, err := awsIAMConnOptions(context.Background(), config)
	if err == nil {
		t.Fatal("expected an error when a region is configured but no credentials are available")
	}
	if opts != nil {
		t.Fatalf("expected nil opts on error, got %d option(s)", len(opts))
	}
}

// Credentials and a region both resolve: RDS IAM is engaged and exactly one
// BeforeConnect option is returned. The auth token is only created when
// the hook is called, so no network call happens here.
func TestAWSIAMConnOptions_CredentialsAndRegion_ReturnsOption(t *testing.T) {
	awstest.CleanEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")

	config := mustParseConfig(t, "postgres://user@mydb.abc123.us-east-1.rds.amazonaws.com:5432/db")
	opts, err := awsIAMConnOptions(context.Background(), config)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(opts) != 1 {
		t.Fatalf("expected exactly one conn option, got %d", len(opts))
	}
}
