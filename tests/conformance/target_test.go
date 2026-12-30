// Package conformance runs one set of tests against a real etcd and against
// kine, so that "behaves like etcd" is a check and not an opinion.
package conformance

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/url"
	"os"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/app"
	"github.com/k3s-io/kine/pkg/drivers/sqlite"
	"github.com/k3s-io/kine/pkg/endpoint"
	"github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap"
)

const (
	targetEnv = "KINE_CONFORMANCE_TARGET"
	dsnEnv    = "KINE_CONFORMANCE_DSN"

	targetEtcd         = "etcd"
	targetKineSQLite   = "kine-sqlite"
	targetKinePostgres = "kine-postgres"

	// requestTimeout bounds one request, or one wait for an event that is
	// expected right away.
	requestTimeout = 15 * time.Second
)

func TestMain(m *testing.M) {
	// kine logs every unsupported request as an error; keep only what stops it
	logrus.SetLevel(logrus.FatalLevel)
	m.Run()
}

// currentTarget returns the server the tests run against. Without the
// variable they run against kine on sqlite, which needs nothing but the
// checkout.
func currentTarget(t testing.TB) string {
	t.Helper()
	target := os.Getenv(targetEnv)
	switch target {
	case "":
		return targetKineSQLite
	case targetEtcd, targetKineSQLite, targetKinePostgres:
		return target
	}
	t.Fatalf("%s=%q: want %s, %s or %s", targetEnv, target, targetEtcd, targetKineSQLite, targetKinePostgres)
	return ""
}

// conform runs body against a fresh server of the current target.
//
// A test listed in knownDifferences is still run on kine: it has to fail the
// way the list says. It is then reported as skipped with the reason, and as
// failed when it passes or fails another way. The body must not skip: a skip
// goes to the real test and would read as a pass.
func conform(t *testing.T, body func(t testing.TB, c *clientv3.Client)) {
	t.Helper()
	t.Parallel()

	target := currentTarget(t)
	client := newClient(t, target)

	diff, known := knownDifferences[t.Name()]
	if target == targetEtcd || !known {
		body(t, client)
		return
	}

	failures := observeFailure(t, func(t testing.TB) { body(t, client) })
	if len(failures) == 0 {
		t.Fatalf("listed as a known difference from etcd, but passes on %s: remove it from knownDifferences and from README.md", target)
	}
	if !diff.matches(failures) {
		t.Fatalf("listed as a known difference from etcd failing with %q, but fails another way on %s: %q", diff.failure, target, failures)
	}
	t.Skipf("KNOWN DIFFERENCE from etcd on %s: %s %q", target, diff.reason, failures)
}

// newClient starts a server of the given target, stopped with the test, and
// returns a client connected to it.
func newClient(t testing.TB, target string) *clientv3.Client {
	t.Helper()

	if target == targetEtcd {
		return connect(t, target, startEtcd(t))
	}
	return connect(t, target, startKine(t, kineBackend(t, target)))
}

// kineBackend returns the address of an empty database for the kine target.
func kineBackend(t testing.TB, target string) string {
	t.Helper()
	if target == targetKinePostgres {
		return postgresEndpoint(t)
	}
	return fmt.Sprintf("sqlite://%s/state.db?%s", t.TempDir(), sqlite.DefaultParams)
}

// connect returns a client of a running server, once the server answers.
func connect(t testing.TB, target string, endpoints []string) *clientv3.Client {
	t.Helper()

	client, err := clientv3.New(clientv3.Config{
		Endpoints:   endpoints,
		DialTimeout: requestTimeout,
		Logger:      zap.NewNop(),
	})
	if err != nil {
		t.Fatalf("connecting to %s: %v", target, err)
	}
	t.Cleanup(func() { client.Close() })

	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	if _, err := client.Get(ctx, "/conformance/ready"); err != nil {
		t.Fatalf("%s is not ready: %v", target, err)
	}
	return client
}

func startEtcd(t testing.TB) []string {
	t.Helper()

	anyPort := []url.URL{{Scheme: "http", Host: "127.0.0.1:0"}}
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.ListenClientUrls = anyPort
	cfg.ListenPeerUrls = anyPort
	// stopping etcd logs errors about its closed listeners
	cfg.LogLevel = "fatal"

	etcd, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatalf("starting etcd: %v", err)
	}
	t.Cleanup(etcd.Close)

	select {
	case <-etcd.Server.ReadyNotify():
	case <-time.After(time.Minute):
		t.Fatal("etcd is not ready after a minute")
	}
	return []string{etcd.Clients[0].Addr().String()}
}

// kineDefaults is asked once: app.Config builds the command line application,
// which writes package variables a running kine reads.
var kineDefaults = sync.OnceValue(func() endpoint.Config { return app.Config(nil) })

func startKine(t testing.TB, backend string) []string {
	t.Helper()
	endpoints, _ := runKine(t, backend)
	return endpoints
}

// runKine starts kine and returns its endpoints and what stops it. It is
// stopped with the test at the latest.
func runKine(t testing.TB, backend string) (endpoints []string, stop func()) {
	t.Helper()

	config := kineDefaults()
	wg := &sync.WaitGroup{}
	config.WaitGroup = wg
	config.Listener = "tcp://127.0.0.1:0"
	config.Endpoint = backend
	config.NotifyInterval = 5 * time.Second
	// compaction happens only when a test asks for it, and at the revision it asks for
	config.CompactInterval = 0
	config.CompactMinRetain = 0
	config.DisableHealthKey = true

	ctx, cancel := context.WithCancel(context.Background())
	stop = func() {
		cancel()
		wg.Wait()
	}
	t.Cleanup(stop)

	kine, err := endpoint.Listen(ctx, config)
	if err != nil {
		t.Fatalf("starting kine: %v", err)
	}
	return kine.Endpoints, stop
}

// postgresEndpoint gives every test its own database on the server from the
// environment: kine creates a missing database itself.
func postgresEndpoint(t testing.TB) string {
	t.Helper()

	dsn := os.Getenv(dsnEnv)
	if dsn == "" {
		t.Fatalf("%s=%s needs %s, like postgres://user:password@127.0.0.1:5432/postgres?sslmode=disable", targetEnv, targetKinePostgres, dsnEnv)
	}
	u, err := url.Parse(dsn)
	if err != nil || !strings.HasPrefix(u.Scheme, "postgres") {
		// the value may hold a password: do not print it
		t.Fatalf("%s is not a postgres:// URL", dsnEnv)
	}
	u.Path += fmt.Sprintf("_%.8x", sha256.Sum256([]byte(t.TempDir())))
	return u.String()
}

// difference is a behaviour of etcd that kine does not have yet.
type difference struct {
	// reason says what kine does instead, and what will change it.
	reason string
	// failure is a part of every failure message of the test on kine.
	failure string
}

// knownDifferences lists, by test name, what is known to differ from etcd
// on kine. Keep README.md in step.
var knownDifferences = map[string]difference{
	"TestKeyVersionCountsWrites": {
		reason:  "kine does not keep the version of a key, it is always 0",
		failure: "version = 0 after write 1",
	},
	"TestK8sLeaseSharedByKeys": {
		reason:  "kine deletes the keys of an ended lease one after another: every delete is a revision of its own",
		failure: "keys of one lease were deleted at revisions",
	},
}

// matches reports whether the test failed the way the difference says.
func (d difference) matches(failures []string) bool {
	if len(failures) == 0 {
		return false
	}
	// every message: a failure that is not listed must not hide behind the listed one
	for _, failure := range failures {
		if !strings.Contains(failure, d.failure) {
			return false
		}
	}
	return true
}

// observeFailure runs body and returns its failure messages instead of
// failing t.
func observeFailure(t testing.TB, body func(t testing.TB)) []string {
	t.Helper()

	observer := &failureObserver{TB: t}
	done := make(chan struct{})
	// its own goroutine: FailNow ends the goroutine it is called from
	go func() {
		defer close(done)
		body(observer)
	}()
	<-done
	return observer.failures
}

// failureObserver is a testing.TB that records failures and passes
// everything else to the real one.
type failureObserver struct {
	testing.TB
	failures []string
}

func (o *failureObserver) Failed() bool { return len(o.failures) > 0 }

func (o *failureObserver) Fail() { o.failures = append(o.failures, "failed without a message") }

func (o *failureObserver) FailNow() {
	o.Fail()
	// ends the goroutine the way testing.T does, running deferred calls
	runtime.Goexit()
}

func (o *failureObserver) Error(args ...any) {
	o.failures = append(o.failures, strings.TrimSuffix(fmt.Sprintln(args...), "\n"))
}

func (o *failureObserver) Errorf(format string, args ...any) {
	o.failures = append(o.failures, fmt.Sprintf(format, args...))
}

func (o *failureObserver) Fatal(args ...any) {
	o.Error(args...)
	runtime.Goexit()
}

func (o *failureObserver) Fatalf(format string, args ...any) {
	o.Errorf(format, args...)
	runtime.Goexit()
}
