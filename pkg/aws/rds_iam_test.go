package aws

import (
	"strings"
	"testing"
	"time"

	awstest "github.com/k3s-io/kine/pkg/aws/test"
	"github.com/minio/minio-go/v7/pkg/credentials"
)

// BuildRDSIAMAuthToken must produce a SigV4 presigned "connect" request for the
// rds-db service that is byte-for-byte identical to the token the AWS SDK's
// rds/auth.BuildAuthToken produces for the same inputs. These golden values were
// captured from that SDK function at the fixed signing time below, both with and
// without a session token — an exact match is what RDS validates against.
func TestBuildRDSIAMAuthToken_MatchesAWSSDK(t *testing.T) {
	signTime := time.Date(2026, 8, 1, 5, 12, 4, 0, time.UTC)
	const (
		endpoint = "mydb.abc123.us-east-1.rds.amazonaws.com:5432"
		region   = "us-east-1"
		dbUser   = "iamuser"
		ak       = "AKIAIOSFODNN7EXAMPLE"
		sk       = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
	)

	tests := []struct {
		name         string
		sessionToken string
		want         string
	}{
		{
			name: "without session token",
			want: "mydb.abc123.us-east-1.rds.amazonaws.com:5432?Action=connect&DBUser=iamuser&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20260801%2Fus-east-1%2Frds-db%2Faws4_request&X-Amz-Date=20260801T051204Z&X-Amz-Expires=900&X-Amz-SignedHeaders=host&X-Amz-Signature=c48dbba92abac759166815b4dc2bc4ec48416dfd1ebcf95e3e3f6547e174ef99",
		},
		{
			name:         "with session token",
			sessionToken: "sess+tok/en=abc",
			want:         "mydb.abc123.us-east-1.rds.amazonaws.com:5432?Action=connect&DBUser=iamuser&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20260801%2Fus-east-1%2Frds-db%2Faws4_request&X-Amz-Date=20260801T051204Z&X-Amz-Expires=900&X-Amz-Security-Token=sess%2Btok%2Fen%3Dabc&X-Amz-SignedHeaders=host&X-Amz-Signature=3f15459cce5b78e02696226293422728ac4ea6f36415fc764d6e3b94a10ca086",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := BuildRDSIAMAuthToken(endpoint, region, dbUser, credentials.Value{
				AccessKeyID:     ak,
				SecretAccessKey: sk,
				SessionToken:    tt.sessionToken,
			}, signTime)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tt.want {
				t.Fatalf("token mismatch\n got: %s\nwant: %s", got, tt.want)
			}
		})
	}
}

// RDSIAMTokenGenerator is only ever called by a driver once it has already
// established that the DSN carries no password, so these tests exercise its
// remaining job: rule out local databases, resolve the AWS region, probe the
// minio-go credential chain, and decide between engaging RDS IAM and skipping
// all AWS work for a non-AWS environment.

const rdsHost = "mydb.abc123.us-east-1.rds.amazonaws.com"

// In a non-AWS environment no region resolves, so the generator must be skipped
// entirely rather than error — leaving normal passwordless auth in place.
func TestRDSIAMTokenGenerator_NoAWSConfig_SkipsAWS(t *testing.T) {
	awstest.CleanEnv(t)

	token, err := RDSIAMTokenGenerator(rdsHost)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if token != nil {
		t.Fatal("expected a nil generator when AWS config cannot be loaded")
	}
}

// An RDS instance is never local, so a loopback or unix socket host must skip
// AWS even when kine itself runs in AWS with credentials available.
func TestRDSIAMTokenGenerator_LocalHost_SkipsAWS(t *testing.T) {
	hosts := []string{
		"localhost",
		"LocalHost.",
		"db.localhost",
		"127.0.0.1",
		"127.4.5.6",
		"::1",
		"[::1]",
		"/var/run/postgresql",
		"",
	}
	for _, host := range hosts {
		t.Run(host, func(t *testing.T) {
			awstest.CleanEnv(t)
			t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
			t.Setenv("AWS_REGION", "us-east-1")

			token, err := RDSIAMTokenGenerator(host)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if token != nil {
				t.Fatalf("expected a nil generator for local host %q", host)
			}
		})
	}
}

// A region resolves (so we are in an AWS environment) but no credentials do:
// RDS IAM is intended, so a failure to load credentials must be a hard error
// rather than a silent fall back to passwordless auth.
func TestRDSIAMTokenGenerator_RegionButNoCredentials_Errors(t *testing.T) {
	awstest.CleanEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	token, err := RDSIAMTokenGenerator(rdsHost)
	if err == nil {
		t.Fatal("expected an error when a region is configured but no credentials are available")
	}
	if token != nil {
		t.Fatal("expected a nil generator on error")
	}
}

// Credentials and a region both resolve: RDS IAM is engaged and the returned
// generator signs a token for the endpoint and user it is given.
func TestRDSIAMTokenGenerator_CredentialsAndRegion_ReturnsGenerator(t *testing.T) {
	awstest.CleanEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")

	token, err := RDSIAMTokenGenerator(rdsHost)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if token == nil {
		t.Fatal("expected a generator when both a region and credentials are available")
	}

	got, err := token(rdsHost+":5432", "iamuser")
	if err != nil {
		t.Fatalf("unexpected error generating token: %v", err)
	}
	for _, want := range []string{
		"mydb.abc123.us-east-1.rds.amazonaws.com:5432?",
		"DBUser=iamuser",
		"us-east-1%2Frds-db",
		"X-Amz-Signature=",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("token %q does not contain %q", got, want)
		}
	}
}
