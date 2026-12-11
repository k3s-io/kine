package testserver

import (
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"net/url"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/app"
	"github.com/k3s-io/kine/pkg/drivers/sqlite"
	"github.com/k3s-io/kine/pkg/endpoint"
	"github.com/sirupsen/logrus"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/kubernetes"
	"go.etcd.io/etcd/server/v3/embed"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest"
	"google.golang.org/grpc"
	k8stestserver "k8s.io/apiserver/pkg/storage/etcd3/testserver"
	storagetesting "k8s.io/apiserver/pkg/storage/testing"
)

// This is a drop-in replacement for the embedded etcd test server at:
// https://github.com/kubernetes/kubernetes/blob/v1.34.1/staging/src/k8s.io/apiserver/pkg/storage/etcd3/testserver/test_server.go

// Additional stuff on top of testing.T or ktesting.TContext needed by this package
type T interface {
	k8stestserver.T

	Output() io.Writer
	Context() context.Context
	Fatalf(format string, args ...any)
}

func newTestConfig(t T) *embed.Config {
	cfg := embed.NewConfig()

	cfg.Dir = t.TempDir()
	cfg.ListenClientUrls = []url.URL{{Scheme: "unix", Path: cfg.Dir + "/kine.sock"}}
	cfg.WatchProgressNotifyInterval = 5 * time.Second
	os.Chmod(cfg.Dir, 0700)
	return cfg
}

func RunEtcd(kt k8stestserver.T, tweakConfig ...func(cfg *embed.Config)) *kubernetes.Client {
	kt.Helper()

	t, ok := kt.(T)
	if !ok {
		kt.Fatal("Failed convert testserver.T to T")
	}

	logrus.SetLevel(logrus.TraceLevel)
	logrus.SetFormatter(&logrus.TextFormatter{
		FullTimestamp:   true,
		TimestampFormat: time.RFC3339Nano,
	})

	logrus.SetOutput(t.Output())

	cfg := newTestConfig(t)
	for _, f := range tweakConfig {
		f(cfg)
	}

	ctx, cancel := context.WithCancel(t.Context())
	wg := &sync.WaitGroup{}
	t.Cleanup(func() {
		cancel()
		wg.Wait()
	})

	config := app.Config(nil)
	config.WaitGroup = wg
	config.Listener = cfg.ListenClientUrls[0].String()
	config.NotifyInterval = cfg.WatchProgressNotifyInterval
	config.CompactInterval = 0
	config.CompactMinRetain = 0
	config.DisableHealthKey = true

	// use a unique database for each test
	dsn, err := setDatabasePath(config.Endpoint, cfg.Dir)
	if err != nil {
		t.Fatalf("Failed to set database path: %v", err)
	}
	config.Endpoint = dsn
	setObjectStorePath(&config, cfg.Dir)

	e, err := endpoint.Listen(ctx, config)
	if err != nil {
		t.Fatal(err)
	}

	tlsConfig, err := e.TLSConfig.ClientConfig()
	if err != nil {
		t.Fatal(err)
	}

	// We don't have a ready channel, so just sleep for a bit
	time.Sleep(time.Second)

	client, err := kubernetes.New(clientv3.Config{
		TLS:         tlsConfig,
		Endpoints:   e.Endpoints,
		DialTimeout: 10 * time.Second,
		DialOptions: []grpc.DialOption{grpc.WithBlock()},
		Logger:      zaptest.NewLogger(t, zaptest.Level(zapcore.ErrorLevel)).Named("etcd-client"),
	})
	if err != nil {
		t.Fatal(err)
	}
	kubernetesRecorder := storagetesting.NewKubernetesRecorder(client.Kubernetes)
	client.KV = storagetesting.NewKVRecorder(client.KV, kubernetesRecorder)
	client.Kubernetes = kubernetesRecorder
	return client
}

// setObjectStorePath isolates remote state for drivers whose local database
// path is not enough to separate test instances.
func setObjectStorePath(config *endpoint.Config, dir string) {
	scheme, _, _ := strings.Cut(config.Endpoint, "://")
	if scheme != "t4" || config.S3Config.Bucket == "" {
		return
	}

	folder := strings.TrimSuffix(config.S3Config.Folder, "/")
	hash := databaseHash(dir)
	if folder == "" {
		config.S3Config.Folder = hash
		return
	}
	config.S3Config.Folder = folder + "/" + hash
}

func setDatabasePath(endpoint, dir string) (string, error) {
	// append a hash of the temp dir to the db name for remote engines where we cannot set the db path directly
	hash := databaseHash(dir)
	scheme, dsn, _ := strings.Cut(endpoint, "://")
	switch scheme {
	case "split":
		// use the logic for whatever the actual driver is to inject the dir
		dsn, driverName, _ := strings.Cut(dsn, "&driver=")
		dsn, err := setDatabasePath(driverName+"://"+dsn, dir)
		if err != nil {
			return "", err
		}
		_, dsn, _ = strings.Cut(dsn, "://")
		return "split://" + dsn + "&driver=" + driverName, nil
	case "memory":
		return endpoint, nil
	case "", "sqlite", "litestream":
		// empty scheme means default sqlite db
		if scheme == "" {
			scheme = "sqlite"
		}
		return fmt.Sprintf("%s://%s/state.db?%s", scheme, dir, sqlite.DefaultParams), nil
	case "nats", "jetstream":
		// nats doesn't have databases, so set the bucket param instead
		ep, err := url.Parse(endpoint)
		if err != nil {
			return "", err
		}
		v := ep.Query()
		v.Set("bucket", hash)
		ep.RawQuery = v.Encode()
		if ep.Host == "" {
			ep.Opaque = "//" + ep.Path
		}
		return ep.String(), nil
	case "mysql":
		//  mysql DSNs are not valid URLs, so just insert the hash before the query string, if any
		path, query, _ := strings.Cut(endpoint, "?")
		return path + hash + "?" + query, nil
	case "t4":
		hash = dir
		fallthrough
	default:
		ep, err := url.Parse(endpoint)
		if err != nil {
			return "", err
		}
		ep.Path += hash
		return ep.String(), nil
	}
}

func databaseHash(dir string) string {
	return fmt.Sprintf("%.8x", sha256.Sum256([]byte(dir)))
}
