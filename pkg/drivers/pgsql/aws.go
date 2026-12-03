package pgsql

import (
	"context"
	"net"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/k3s-io/kine/pkg/aws"
	"github.com/sirupsen/logrus"
)

// awsIAMConnOptions returns the pgx stdlib connection options required to
// authenticate to Postgres via RDS IAM when no password is supplied in the
// datastore DSN.
//
// Returns nil if RDS IAM was not intended or cannot be used safely, so normal
// passwordless authentication remains in place.
func awsIAMConnOptions(config *pgx.ConnConfig) []stdlib.OptionOpenDB {
	// For a unix socket connection pgx carries the socket directory in Host,
	// which counts as a local host along with loopback addresses.
	token := aws.RDSIAMTokenGenerator(config.Host)
	if token == nil {
		return nil
	}

	if reason := iamUnsupportedReason(config); reason != "" {
		logrus.Warnf("No password supplied in datastore DSN and AWS credentials are available, but %s; not using RDS IAM authentication", reason)
		return nil
	}

	logrus.Infof("No password supplied in datastore DSN; using AWS credential chain to generate RDS IAM authentication tokens for user %q", config.User)

	// The token is regenerated for every new connection, so the ~15 minute token
	// lifetime is honoured as the connection pool opens and recycles connections.
	// The token is only required for the initial handshake, so it is safe to generate it in a BeforeConnect hook.
	hook := func(_ context.Context, connConfig *pgx.ConnConfig) error {
		endpoint := net.JoinHostPort(connConfig.Host, strconv.Itoa(int(connConfig.Port)))
		password, err := token(endpoint, connConfig.User)
		if err != nil {
			return err
		}
		connConfig.Password = password
		return nil
	}
	return []stdlib.OptionOpenDB{stdlib.OptionBeforeConnect(hook)}
}

// iamUnsupportedReason reports why RDS IAM must not be used for config, or ""
// if it can be. pgx tries config.Fallbacks with the same password, so every
// attempt must use TLS (sslmode=prefer and allow add a plaintext attempt that
// would leak the token) and target the host the token is signed for. A client
// certificate means the server authenticates with that instead.
func iamUnsupportedReason(config *pgx.ConnConfig) string {
	if config.TLSConfig == nil {
		return "TLS is not enabled (use sslmode=require or stricter)"
	}
	if len(config.TLSConfig.Certificates) > 0 || config.TLSConfig.GetClientCertificate != nil {
		return "a TLS client certificate is configured"
	}
	for _, fb := range config.Fallbacks {
		if fb.TLSConfig == nil {
			return "the connection may fall back to plaintext (use sslmode=require or stricter)"
		}
		if fb.Host != config.Host || fb.Port != config.Port {
			return "multiple hosts are configured"
		}
	}
	return ""
}
