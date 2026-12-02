// Package aws provides the AWS building blocks kine needs to authenticate to
// RDS databases via IAM: resolving the region, loading credentials from the
// standard AWS credential chain (using minio-go), and generating RDS IAM
// authentication tokens. It is deliberately free of any database-driver
// specifics so it can be shared across drivers.
package aws

import (
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/minio/minio-go/v7/pkg/credentials"
)

// credentialsTimeout bounds each HTTP request made while retrieving
// credentials: EC2 IMDS, the ECS/EKS container credentials endpoint, or STS for
// IRSA web identity. Unlike the link-local region lookup, the latter may cross
// the internet, so it is given more headroom than imdsRegionTimeout.
const credentialsTimeout = 5 * time.Second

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

// Credentials builds a minio-go credential chain covering the common sources
// of the AWS default credential provider: static environment variables, static
// keys in the shared credentials file, and finally the IAM provider (EC2 IMDS,
// ECS, EKS Pod Identity and IRSA web-identity).
//
// Unlike the AWS SDKs, shared-config profiles that assume a role or use SSO
// (role_arn, source_profile, sso_*, credential_process) are not resolved.
//
// Only the bare EC2 IMDS path performs a blocking call to the link-local
// metadata endpoint, so AWS_EC2_METADATA_DISABLED is honoured (as the AWS SDKs
// do) to skip the IAM provider in non-AWS environments — unless container or
// web-identity credentials are configured, which never touch IMDS.
func Credentials() *credentials.Credentials {
	return credentials.NewChainCredentials(providers())
}

func providers() []credentials.Provider {
	providers := []credentials.Provider{
		&credentials.EnvAWS{},
		&credentials.FileAWSCredentials{},
	}
	if !imdsDisabled() || hasContainerOrWebIdentityCreds() {
		providers = append(providers, &credentials.IAM{
			Client: &http.Client{Timeout: credentialsTimeout},
		})
	}
	return providers
}

// Retrieve resolves a concrete credential value from the given chain using a
// bounded HTTP context, so credential retrieval never blocks indefinitely.
func Retrieve(creds *credentials.Credentials) (credentials.Value, error) {
	return creds.GetWithContext(&credentials.CredContext{
		Client: &http.Client{Timeout: credentialsTimeout},
	})
}

// providerErrors explains why the credential chain came back empty. minio-go's
// chain discards each provider's error and returns anonymous credentials, so
// query the providers individually to recover the reasons.
func providerErrors() error {
	cc := &credentials.CredContext{Client: &http.Client{Timeout: credentialsTimeout}}
	var msgs []string
	for _, p := range providers() {
		if _, err := p.RetrieveWithCredContext(cc); err != nil {
			msgs = append(msgs, fmt.Sprintf("%T: %v", p, err))
		}
	}
	if len(msgs) == 0 {
		return nil
	}
	return errors.New(strings.Join(msgs, "; "))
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
