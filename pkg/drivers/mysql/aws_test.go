package mysql

import (
	"context"
	"errors"
	"net"
	"testing"

	"github.com/go-sql-driver/mysql"
	awstest "github.com/k3s-io/kine/pkg/aws/test"
)

// applyAWSIAMAuth is only ever called by prepareConfig once it has already
// established that the DSN carries no password, so these tests exercise its
// remaining job: turn the shared decision made by aws.RDSIAMTokenGenerator into
// driver config. The decision itself is covered in the aws package.

func mustParseDSN(t *testing.T, dsn string) *mysql.Config {
	t.Helper()
	config, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatalf("failed to parse dsn %q: %v", dsn, err)
	}
	return config
}

// awsCredentialEnv puts the process in an AWS environment with static
// credentials, so RDS IAM is engaged without any network access.
func awsCredentialEnv(t *testing.T) {
	t.Helper()
	awstest.CleanEnv(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "AKIAEXAMPLE")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_REGION", "us-east-1")
}

// In a non-AWS environment no region resolves, so the function must skip AWS
// entirely rather than error — leaving normal passwordless auth in place.
func TestApplyAWSIAMAuth_NoAWSConfig_SkipsAWS(t *testing.T) {
	awstest.CleanEnv(t)

	config := mustParseDSN(t, "user@tcp(mydb.abc123.us-east-1.rds.amazonaws.com:3306)/kine")
	if err := applyAWSIAMAuth(config); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if config.AllowCleartextPasswords {
		t.Fatal("expected cleartext passwords to stay disabled when AWS config cannot be loaded")
	}
}

// A region resolves (so we are in an AWS environment) but no credentials do:
// RDS IAM is intended, so a failure to load credentials must be a hard error
// rather than a silent fall back to passwordless auth.
func TestApplyAWSIAMAuth_RegionButNoCredentials_Errors(t *testing.T) {
	awstest.CleanEnv(t)
	t.Setenv("AWS_REGION", "us-east-1")

	config := mustParseDSN(t, "user@tcp(mydb.abc123.us-east-1.rds.amazonaws.com:3306)/kine")
	if err := applyAWSIAMAuth(config); err == nil {
		t.Fatal("expected an error when a region is configured but no credentials are available")
	}
}

// RDS is only ever reached over TCP, so a unix socket DSN must skip AWS even in
// an AWS environment, rather than failing a local passwordless connection.
func TestApplyAWSIAMAuth_UnixSocket_SkipsAWS(t *testing.T) {
	awsCredentialEnv(t)

	config := mustParseDSN(t, "root@unix(/var/run/mysqld/mysqld.sock)/kine")
	if err := applyAWSIAMAuth(config); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if config.AllowCleartextPasswords {
		t.Fatal("expected cleartext passwords to stay disabled for a unix socket connection")
	}
}

// A local database is never an RDS instance, so the host from the DSN must be
// passed through to the shared decision and AWS skipped, even in an AWS
// environment with credentials available.
func TestApplyAWSIAMAuth_LocalHost_SkipsAWS(t *testing.T) {
	awsCredentialEnv(t)

	config := mustParseDSN(t, "root@tcp(127.0.0.1:3306)/kine")
	if err := applyAWSIAMAuth(config); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if config.AllowCleartextPasswords {
		t.Fatal("expected cleartext passwords to stay disabled for a local host")
	}
}

// Credentials and a region both resolve: RDS IAM is engaged, which requires the
// cleartext password plugin the auth token is sent with.
func TestApplyAWSIAMAuth_CredentialsAndRegion_EnablesIAM(t *testing.T) {
	awsCredentialEnv(t)

	config := mustParseDSN(t, "user@tcp(mydb.abc123.us-east-1.rds.amazonaws.com:3306)/kine?tls=true")
	if err := applyAWSIAMAuth(config); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !config.AllowCleartextPasswords {
		t.Fatal("expected cleartext passwords to be enabled for RDS IAM authentication")
	}
}

// The token is generated per connection by a BeforeConnect hook, which the
// driver invokes before dialing. Blocking the dial proves the hook is wired up
// and generated a token without error; no network access takes place.
func TestApplyAWSIAMAuth_GeneratesTokenBeforeConnect(t *testing.T) {
	awsCredentialEnv(t)

	config := mustParseDSN(t, "user@tcp(mydb.abc123.us-east-1.rds.amazonaws.com:3306)/kine?tls=true")
	if err := applyAWSIAMAuth(config); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	errDial := errors.New("dial blocked by test")
	var dialed string
	config.DialFunc = func(_ context.Context, _, addr string) (net.Conn, error) {
		dialed = addr
		return nil, errDial
	}

	connector, err := mysql.NewConnector(config)
	if err != nil {
		t.Fatalf("failed to create connector: %v", err)
	}
	if _, err := connector.Connect(context.Background()); !errors.Is(err, errDial) {
		t.Fatalf("expected the blocked dial error, got: %v", err)
	}
	if dialed != "mydb.abc123.us-east-1.rds.amazonaws.com:3306" {
		t.Fatalf("unexpected dial address %q", dialed)
	}
}

func TestTLSEnabled(t *testing.T) {
	tests := []struct {
		dsn  string
		want bool
	}{
		{dsn: "user@tcp(db:3306)/kine", want: false},
		{dsn: "user@tcp(db:3306)/kine?tls=false", want: false},
		{dsn: "user@tcp(db:3306)/kine?tls=true", want: true},
		{dsn: "user@tcp(db:3306)/kine?tls=skip-verify", want: true},
	}
	for _, tt := range tests {
		t.Run(tt.dsn, func(t *testing.T) {
			if got := tlsEnabled(mustParseDSN(t, tt.dsn)); got != tt.want {
				t.Fatalf("tlsEnabled(%q) = %v, want %v", tt.dsn, got, tt.want)
			}
		})
	}
}
