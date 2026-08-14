// Package aws provides the AWS building blocks kine needs to authenticate to
// RDS databases via IAM: resolving the region, loading credentials from the
// standard AWS credential chain (using minio-go), and generating RDS IAM
// authentication tokens. It is deliberately free of any database-driver
// specifics so it can be shared across drivers.
package aws

import (
	"net/http"
	"os"

	"github.com/minio/minio-go/v7/pkg/credentials"
)

// Region resolves the AWS region, preferring AWS_REGION, then
// AWS_DEFAULT_REGION, and finally the EC2 instance metadata service (IMDS) —
// mirroring the AWS SDK's default resolution chain (config.WithEC2IMDSRegion).
// It returns an empty string when no region can be resolved, which callers can
// treat as "not an AWS environment".
//
// The IMDS lookup is skipped when AWS_EC2_METADATA_DISABLED is set, and is
// bounded by a short timeout so a non-EC2 environment fails fast rather than
// hanging on the link-local metadata address.
func Region() string {
	if r := os.Getenv("AWS_REGION"); r != "" {
		return r
	}
	if r := os.Getenv("AWS_DEFAULT_REGION"); r != "" {
		return r
	}
	if imdsDisabled() {
		return ""
	}
	return regionFromIMDS()
}

// Credentials builds a minio-go credential chain equivalent to the AWS default
// credential provider: static environment variables, the shared credentials
// file, and finally the IAM provider (EC2 IMDS, ECS, EKS Pod Identity and IRSA
// web-identity).
//
// Only the bare EC2 IMDS path performs a blocking call to the link-local
// metadata endpoint, so AWS_EC2_METADATA_DISABLED is honoured (as the AWS SDKs
// do) to skip the IAM provider in non-AWS environments — unless container or
// web-identity credentials are configured, which never touch IMDS.
func Credentials() *credentials.Credentials {
	providers := []credentials.Provider{
		&credentials.EnvAWS{},
		&credentials.FileAWSCredentials{},
	}
	if !imdsDisabled() || hasContainerOrWebIdentityCreds() {
		providers = append(providers, &credentials.IAM{
			Client: &http.Client{Timeout: imdsTimeout},
		})
	}
	return credentials.NewChainCredentials(providers)
}

// Retrieve resolves a concrete credential value from the given chain using a
// bounded HTTP context, so credential retrieval never blocks indefinitely.
func Retrieve(creds *credentials.Credentials) (credentials.Value, error) {
	return creds.GetWithContext(&credentials.CredContext{
		Client: &http.Client{Timeout: imdsTimeout},
	})
}

// hasContainerOrWebIdentityCreds reports whether ECS/EKS container or IRSA
// web-identity credentials are configured. These credential sources are served
// by the IAM provider but never contact the EC2 metadata endpoint.
func hasContainerOrWebIdentityCreds() bool {
	for _, k := range []string{
		"AWS_WEB_IDENTITY_TOKEN_FILE",
		"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI",
		"AWS_CONTAINER_CREDENTIALS_FULL_URI",
	} {
		if os.Getenv(k) != "" {
			return true
		}
	}
	return false
}
