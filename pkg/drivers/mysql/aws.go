package mysql

import (
	"context"
	"net"

	"github.com/go-sql-driver/mysql"
	"github.com/k3s-io/kine/pkg/aws"
	"github.com/sirupsen/logrus"
)

// applyAWSIAMAuth configures config to authenticate to MySQL/MariaDB via RDS
// IAM when no password is supplied in the datastore DSN.
//
// It is a no-op if the connection is not over TCP (RDS is never reached over a
// unix socket), if the database is local, or if we are not in an AWS
// environment, i.e. RDS IAM was not intended, so normal passwordless
// authentication remains in place.
func applyAWSIAMAuth(config *mysql.Config) error {
	if config.Net != "tcp" {
		logrus.Debugf("No password supplied in datastore DSN and the connection uses %q rather than tcp; assuming non-AWS passwordless authentication", config.Net)
		return nil
	}

	// Addr is normalized to host:port for tcp connections.
	host, _, err := net.SplitHostPort(config.Addr)
	if err != nil {
		host = config.Addr
	}

	token, err := aws.RDSIAMTokenGenerator(host)
	if err != nil || token == nil {
		return err
	}

	logrus.Infof("No password supplied in datastore DSN; using AWS credential chain to generate RDS IAM authentication tokens for user %q", config.User)

	if !tlsEnabled(config) {
		logrus.Warnf("RDS IAM authentication requires TLS but none is configured; the connection is likely to be rejected")
	}

	// RDS answers an IAM login with the mysql_clear_password client plugin, as
	// the auth token is sent verbatim as the password. The driver refuses that
	// plugin unless cleartext passwords are explicitly allowed, which is why TLS
	// matters above.
	config.AllowCleartextPasswords = true

	// The token is regenerated for every new connection, so the ~15 minute token
	// lifetime is honoured as the connection pool opens and recycles connections.
	// The token is only required for the initial handshake, so it is safe to
	// generate it in a BeforeConnect hook. The hook is passed a copy of the
	// config, so mutating it affects only the connection being established.
	return config.Apply(mysql.BeforeConnect(func(_ context.Context, connConfig *mysql.Config) error {
		// Addr is normalized to host:port for tcp connections, which is the form
		// the token must be signed for.
		password, err := token(connConfig.Addr, connConfig.User)
		if err != nil {
			return err
		}
		connConfig.Passwd = password
		return nil
	}))
}

// tlsEnabled reports whether config will connect over TLS. TLS holds a config
// supplied directly by kine and takes precedence over TLSConfig, which names a
// registered config and is only resolved once the connector normalizes the
// config.
func tlsEnabled(config *mysql.Config) bool {
	return config.TLS != nil || (config.TLSConfig != "" && config.TLSConfig != "false")
}
