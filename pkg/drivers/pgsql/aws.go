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
// Returns nil if the database is local or we are not in an AWS environment,
// i.e. RDS IAM was not intended, so normal passwordless authentication remains in place.
func awsIAMConnOptions(_ context.Context, config *pgx.ConnConfig) ([]stdlib.OptionOpenDB, error) {
	// For a unix socket connection pgx carries the socket directory in Host,
	// which counts as a local host along with loopback addresses.
	token, err := aws.RDSIAMTokenGenerator(config.Host)
	if err != nil || token == nil {
		return nil, err
	}

	logrus.Infof("No password supplied in datastore DSN; using AWS credential chain to generate RDS IAM authentication tokens for user %q", config.User)

	if config.TLSConfig == nil {
		logrus.Warnf("RDS IAM authentication requires TLS but sslmode appears to be disabled; the connection is likely to be rejected")
	}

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
	return []stdlib.OptionOpenDB{stdlib.OptionBeforeConnect(hook)}, nil
}
