package aws

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/sirupsen/logrus"
)

const (
	// rdsSigningService is the SigV4 service name used when signing RDS IAM
	// authentication tokens.
	rdsSigningService = "rds-db"
	// rdsIAMTokenExpirySeconds is the validity window RDS grants an IAM auth
	// token. The token is regenerated for every new connection, so this bounds
	// how long an individual pooled connection's password stays valid.
	rdsIAMTokenExpirySeconds = 900 // 15 minutes
	// sigV4Algorithm is the SigV4 signing algorithm identifier.
	sigV4Algorithm = "AWS4-HMAC-SHA256"
	// iso8601BasicFormat and shortDateFormat are the timestamp layouts SigV4
	// expects for the X-Amz-Date query parameter and the credential scope.
	iso8601BasicFormat = "20060102T150405Z"
	shortDateFormat    = "20060102"
	// emptyPayloadHash is the SHA-256 of an empty body, which RDS expects for
	// the bodyless presigned "connect" request.
	emptyPayloadHash = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
)

// TokenGenerator returns an RDS IAM authentication token to be used as the
// password when connecting to endpoint (of the form host:port) as dbUser.
// Tokens are short lived, so a generator is invoked for every new connection
// rather than once at startup.
type TokenGenerator func(endpoint, dbUser string) (string, error)

// RDSIAMTokenGenerator decides whether RDS IAM authentication is intended for a
// datastore DSN that carries no password and connects to host, and if so
// returns a generator for the per-connection authentication tokens.
//
// A nil generator is returned when host is local, when no AWS region is
// configured, or when no AWS credentials can be loaded, i.e. RDS IAM was not
// intended or cannot work; callers should then leave normal passwordless
// authentication in place.
func RDSIAMTokenGenerator(host string) TokenGenerator {
	// An RDS instance is always reached over the network, so a local database is
	// one that was never meant to use RDS IAM — even when kine itself runs in AWS.
	if isLocalHost(host) {
		logrus.Debugf("No password supplied in datastore DSN and %q is a local host; assuming non-AWS passwordless authentication", host)
		return nil
	}

	// A configured region is the signal for whether we are in an AWS environment.
	// The AWS credential chain does not resolve a region, so it is read from the
	// standard AWS environment variables (or IMDS). When none is found, treat this
	// as a non-AWS environment where RDS IAM was not intended, and skip it
	// silently so normal passwordless authentication remains in place.
	region := Region()
	if region == "" {
		logrus.Debugf("No password supplied in datastore DSN and no AWS region is configured (AWS_REGION/AWS_DEFAULT_REGION); assuming non-AWS passwordless authentication")
		return nil
	}

	logrus.Debugf("AWS region %q configured; loading AWS credentials for RDS IAM authentication", region)

	// A region alone does not prove RDS IAM was intended: kine may run on EC2
	// without an instance role and connect to a database using trust or client
	// certificate auth. Without credentials, leave passwordless auth in place,
	// but warn since this is also how a misconfigured IAM setup presents.
	creds := Credentials()
	val, err := Retrieve(creds)
	if err == nil && val.AccessKeyID == "" {
		err = providerErrors()
		if err == nil {
			err = errors.New("no credential source found")
		}
	}
	if err != nil {
		logrus.Warnf("No password supplied in datastore DSN and AWS region %q is configured, but AWS credentials could not be loaded; not using RDS IAM authentication: %v", region, err)
		return nil
	}

	return func(endpoint, dbUser string) (string, error) {
		logrus.Debugf("Generating RDS IAM authentication token for user %q at %s", dbUser, endpoint)
		val, err := Retrieve(creds)
		if err != nil {
			return "", fmt.Errorf("failed to load AWS credentials for RDS IAM authentication: %w", err)
		}
		token, err := BuildRDSIAMAuthToken(endpoint, region, dbUser, val, time.Now().UTC())
		if err != nil {
			return "", fmt.Errorf("failed to generate RDS IAM authentication token: %w", err)
		}
		return token, nil
	}
}

// isLocalHost reports whether host refers to a database on the local machine
// rather than a remote RDS endpoint: a loopback address, a localhost name, or a
// unix socket path (which some drivers carry in place of a host).
func isLocalHost(host string) bool {
	if host == "" || strings.HasPrefix(host, "/") {
		return true
	}
	// IPv6 hosts may still carry their brackets, depending on the driver.
	if ip := net.ParseIP(strings.Trim(host, "[]")); ip != nil {
		return ip.IsLoopback()
	}
	name := strings.ToLower(strings.TrimSuffix(host, "."))
	return name == "localhost" || strings.HasSuffix(name, ".localhost")
}

// BuildRDSIAMAuthToken returns an RDS IAM authentication token: a SigV4
// presigned "connect" request for the rds-db service, with the scheme stripped,
// used as the password for the database connection. The token is valid for 15
// minutes from now.
//
// endpoint must be of the form host:port. The output is byte-for-byte identical
// to the AWS SDK's rds/auth.BuildAuthToken for the same inputs.
func BuildRDSIAMAuthToken(endpoint, region, dbUser string, creds credentials.Value, now time.Time) (string, error) {
	// The scheme is arbitrary; it is only needed so the URL parses and to carry
	// the host:port authority. It is stripped from the returned token. No path is
	// set so the emitted token is "host:port?query", matching the AWS SDK exactly;
	// the canonical URI is still signed as "/" below.
	req, err := http.NewRequest(http.MethodGet, "https://"+endpoint, nil)
	if err != nil {
		return "", err
	}

	now = now.UTC()
	amzDate := now.Format(iso8601BasicFormat)
	dateStamp := now.Format(shortDateFormat)
	scope := strings.Join([]string{dateStamp, region, rdsSigningService, "aws4_request"}, "/")

	query := req.URL.Query()
	query.Set("Action", "connect")
	query.Set("DBUser", dbUser)
	query.Set("X-Amz-Algorithm", sigV4Algorithm)
	query.Set("X-Amz-Credential", creds.AccessKeyID+"/"+scope)
	query.Set("X-Amz-Date", amzDate)
	query.Set("X-Amz-Expires", strconv.Itoa(rdsIAMTokenExpirySeconds))
	query.Set("X-Amz-SignedHeaders", "host")
	if creds.SessionToken != "" {
		query.Set("X-Amz-Security-Token", creds.SessionToken)
	}
	// SigV4 requires the canonical query string to use %20 for spaces, whereas
	// url.Values.Encode uses '+'.
	req.URL.RawQuery = strings.ReplaceAll(query.Encode(), "+", "%20")

	// host is the only signed header; it must include the port.
	canonicalHeaders := "host:" + req.URL.Host + "\n"
	canonicalRequest := strings.Join([]string{
		http.MethodGet,
		"/",
		req.URL.RawQuery,
		canonicalHeaders,
		"host",
		emptyPayloadHash,
	}, "\n")

	stringToSign := strings.Join([]string{
		sigV4Algorithm,
		amzDate,
		scope,
		sha256Hex([]byte(canonicalRequest)),
	}, "\n")

	signingKey := deriveSigningKey(creds.SecretAccessKey, dateStamp, region, rdsSigningService)
	signature := hex.EncodeToString(hmacSHA256(signingKey, []byte(stringToSign)))
	req.URL.RawQuery += "&X-Amz-Signature=" + signature

	return strings.TrimPrefix(req.URL.String(), "https://"), nil
}

// deriveSigningKey derives the SigV4 signing key for the given date, region and
// service.
func deriveSigningKey(secretKey, dateStamp, region, service string) []byte {
	kDate := hmacSHA256([]byte("AWS4"+secretKey), []byte(dateStamp))
	kRegion := hmacSHA256(kDate, []byte(region))
	kService := hmacSHA256(kRegion, []byte(service))
	return hmacSHA256(kService, []byte("aws4_request"))
}

func hmacSHA256(key, data []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write(data)
	return h.Sum(nil)
}

func sha256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}
