//go:build ha

package ha

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.uber.org/zap"
)

// The stand: one PostgreSQL and one toxiproxy in docker, started once for
// the test binary, and two kine processes of every test on a database of
// its own. Each kine reaches the database through its own input of the
// proxy, so the way of one kine can be broken alone.

const (
	postgresImage = "postgres:17-alpine"
	// linuxImage is what a kine binary built for Linux runs in: a release
	// of kine is not built for every machine the stand runs on.
	linuxImage = "alpine"
	// oldEnv is the binary of the old release of kine, built for Linux and
	// for the processor of the docker of this machine; scripts/test-ha
	// downloads it and checks its sum.
	oldEnv     = "KINE_HA_OLD"
	proxyImage = "ghcr.io/shopify/toxiproxy:2.12.0"
	// binEnv is a kine binary built elsewhere; without it the stand builds
	// the tree it is in.
	binEnv = "KINE_HA_BIN"
	// peerEnv is a kine binary of another version of the locks: it runs as
	// the first of the two servers, as in a rolling update.
	peerEnv = "KINE_HA_PEER"
	// runEnv names the run: the containers, their label and the directory
	// of the run carry it, so that scripts/test-ha can remove what a run
	// has left.
	runEnv = "KINE_HA_RUN"
	// startLimit is how long anything of the stand may take to come up on a
	// loaded machine.
	startLimit = 2 * time.Minute
)

// proxyPorts are the ports of the two inputs inside the proxy container.
var proxyPorts = [2]string{"15430", "15431"}

// docker is what the test binary has started in docker and beside it.
type docker struct {
	once sync.Once
	err  error

	run string
	dir string
	// bin is the kine binary of the tree.
	bin string
	// database and inputs are the addresses on this machine: of PostgreSQL
	// itself and of the two inputs of the proxy before it.
	database string
	inputs   [2]string
	// proxyAPI is the address of the control API of the proxy.
	proxyAPI string

	mu       sync.Mutex
	kines    map[*kine]struct{}
	tests    int
	failures bool
}

var shared docker

// direct is the client of the control API: never through a proxy of the
// environment.
var direct = &http.Client{Transport: &http.Transport{Proxy: nil}, Timeout: 30 * time.Second}

// TestMain removes the containers when the tests are over or interrupted.
func TestMain(m *testing.M) {
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		<-signals
		shared.remove(true)
		os.Exit(1)
	}()
	code := m.Run()
	shared.remove(code != 0)
}

func (d *docker) name(part string) string {
	return "kine-ha-" + d.run + "-" + part
}

// start brings the containers up once; every later call returns the result
// of the first.
func (d *docker) start() error {
	d.once.Do(func() { d.err = d.bringUp() })
	return d.err
}

func (d *docker) bringUp() error {
	d.run = os.Getenv(runEnv)
	if d.run == "" {
		d.run = fmt.Sprint(os.Getpid())
	}
	d.dir = filepath.Join("/tmp/kine-ha", d.run)
	d.kines = map[*kine]struct{}{}
	if err := os.MkdirAll(d.dir, 0o755); err != nil {
		return err
	}
	if err := d.build(); err != nil {
		return err
	}
	label := "kine-ha-run=" + d.run
	steps := [][]string{
		{"network", "create", "--label", label, d.name("net")},
		{"run", "-d", "--name", d.name("pg"), "--label", label, "--network", d.name("net"),
			"-e", "POSTGRES_PASSWORD=ha", "--tmpfs", "/var/lib/postgresql/data",
			"-p", "127.0.0.1::5432", postgresImage, "-c", "max_connections=300"},
		{"run", "-d", "--name", d.name("proxy"), "--label", label, "--network", d.name("net"),
			"-p", "127.0.0.1::8474", "-p", "127.0.0.1::" + proxyPorts[0], "-p", "127.0.0.1::" + proxyPorts[1], proxyImage},
	}
	for _, step := range steps {
		if _, err := dockerCommand(step...); err != nil {
			return err
		}
	}
	var err error
	if d.database, err = d.published("pg", "5432"); err != nil {
		return err
	}
	if d.proxyAPI, err = d.published("proxy", "8474"); err != nil {
		return err
	}
	for i, port := range proxyPorts {
		if d.inputs[i], err = d.published("proxy", port); err != nil {
			return err
		}
	}
	if err := d.waitDatabase(); err != nil {
		return err
	}
	return d.openInputs()
}

// build puts the kine binary of the run into its directory.
func (d *docker) build() error {
	d.bin = os.Getenv(binEnv)
	if d.bin != "" {
		return nil
	}
	d.bin = filepath.Join(d.dir, "kine")
	build := exec.Command("go", "build", "-o", d.bin, ".")
	build.Dir = filepath.Join("..", "..")
	if out, err := build.CombinedOutput(); err != nil {
		return fmt.Errorf("building kine: %w\n%s", err, out)
	}
	return nil
}

func dockerCommand(args ...string) (string, error) {
	out, err := exec.Command("docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w\n%s", strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out)), nil
}

// published returns the address on this machine of a port of a container.
func (d *docker) published(container, port string) (string, error) {
	out, err := dockerCommand("port", d.name(container), port+"/tcp")
	if err != nil {
		return "", err
	}
	address, _, _ := strings.Cut(out, "\n")
	if _, _, err := net.SplitHostPort(address); err != nil {
		return "", fmt.Errorf("port %s of %s is published as %q: %w", port, container, out, err)
	}
	return address, nil
}

func (d *docker) dsn(address, database string) string {
	return fmt.Sprintf("postgres://postgres:ha@%s/%s?sslmode=disable", address, database)
}

func (d *docker) waitDatabase() error {
	db, err := sql.Open("pgx", d.dsn(d.database, "postgres"))
	if err != nil {
		return err
	}
	defer db.Close()
	return eventually(startLimit, func(ctx context.Context) error { return db.PingContext(ctx) })
}

// openInputs waits for the proxy and makes its two inputs.
func (d *docker) openInputs() error {
	err := eventually(startLimit, func(ctx context.Context) error {
		return d.proxy(ctx, http.MethodGet, "/version", nil)
	})
	if err != nil {
		return err
	}
	for i, port := range proxyPorts {
		input := map[string]any{"name": inputName(i), "listen": "0.0.0.0:" + port, "upstream": d.name("pg") + ":5432", "enabled": true}
		if err := d.proxy(context.Background(), http.MethodPost, "/proxies", input); err != nil {
			return err
		}
	}
	return nil
}

// eventually calls the step, each time with 5 seconds for it, until it
// returns no error or the limit has passed.
func eventually(limit time.Duration, step func(context.Context) error) error {
	deadline := time.Now().Add(limit)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err := step(ctx)
		cancel()
		if err == nil {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("not ready in %s: %w", limit, err)
		}
		time.Sleep(200 * time.Millisecond)
	}
}

// proxy sends one request to the control API of the proxy.
func (d *docker) proxy(ctx context.Context, method, path string, body any) error {
	var payload io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return err
		}
		payload = bytes.NewReader(encoded)
	}
	req, err := http.NewRequestWithContext(ctx, method, "http://"+d.proxyAPI+path, payload)
	if err != nil {
		return err
	}
	resp, err := direct.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	answer, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("proxy: %s %s: %s: %s", method, path, resp.Status, answer)
	}
	return nil
}

// remove kills every kine still running and removes the containers and the
// network of the run; the directory with the logs stays after a failure.
func (d *docker) remove(failed bool) {
	if d.run == "" {
		return
	}
	d.mu.Lock()
	for k := range d.kines {
		k.signal(syscall.SIGKILL)
	}
	failed = failed || d.failures
	d.mu.Unlock()
	// the containers of the run: the database, the proxy, and every kine
	// that ran in one
	remove := []string{"rm", "-f", "-v"}
	if left, err := dockerCommand("ps", "-aq", "--filter", "label=kine-ha-run="+d.run); err == nil {
		remove = append(remove, strings.Fields(left)...)
	}
	steps := [][]string{{"network", "rm", d.name("net")}}
	if len(remove) > 3 {
		steps = [][]string{remove, steps[0]}
	}
	for _, args := range steps {
		if _, err := dockerCommand(args...); err != nil {
			fmt.Fprintln(os.Stderr, err)
		}
	}
	if !failed {
		os.RemoveAll(d.dir)
	}
}

// kineName is what the sessions of a kine are called in the database, in
// the column application_name of pg_stat_activity.
func kineName(i int) string {
	return fmt.Sprintf("kine-%d", i)
}

func inputName(i int) string {
	return fmt.Sprintf("input%d", i)
}

// input is the way of one kine to the database.
type input struct {
	d    *docker
	name string
}

func (in input) call(t testing.TB, method, path string, body any) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := in.d.proxy(ctx, method, "/proxies/"+in.name+path, body); err != nil {
		t.Fatalf("the way of a kine to the database: %v", err)
	}
}

// stall drops every byte on the way, in both directions, and keeps the
// connections; they break when the way is restored. This is a network that
// has gone silent.
func (in input) stall(t testing.TB) {
	t.Helper()
	for _, stream := range []string{"upstream", "downstream"} {
		in.call(t, http.MethodPost, "/toxics", map[string]any{
			"name": "stall-" + stream, "type": "timeout", "stream": stream, "attributes": map[string]any{"timeout": 0},
		})
	}
}

// refuse closes the connections of the way and refuses new ones. This is a
// database that is down.
func (in input) refuse(t testing.TB) {
	t.Helper()
	in.call(t, http.MethodPost, "", map[string]any{"enabled": false})
}

// delay holds every answer of the database back.
func (in input) delay(t testing.TB, by time.Duration) {
	t.Helper()
	in.slow(t, "downstream", by)
}

// hold keeps what the kine and the database send to each other, for up to
// an hour, and passes it on when the way is restored. This is a network
// that delivers late: what a kine wrote before the return of the way
// reaches the database after it.
func (in input) hold(t testing.TB) {
	t.Helper()
	in.slow(t, "upstream", time.Hour)
	in.slow(t, "downstream", time.Hour)
}

func (in input) slow(t testing.TB, stream string, by time.Duration) {
	t.Helper()
	in.call(t, http.MethodPost, "/toxics", map[string]any{
		"name": "delay-" + stream, "type": "latency", "stream": stream, "attributes": map[string]any{"latency": by.Milliseconds()},
	})
}

// restore makes the way as it was at the start.
func (in input) restore(t testing.TB) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, toxic := range []string{"stall-upstream", "stall-downstream", "delay-upstream", "delay-downstream"} {
		// a toxic that was not put is not there to delete
		_ = in.d.proxy(ctx, http.MethodDelete, "/proxies/"+in.name+"/toxics/"+toxic, nil)
	}
	in.call(t, http.MethodPost, "", map[string]any{"enabled": true})
}

// kine is one kine server: a process of this machine, or a container when
// its binary is built for Linux.
type kine struct {
	d      *docker
	name   string
	bin    string
	listen string
	dsn    string
	log    string
	// args are the flags of the test, after the ones of the stand.
	args []string
	// linux, when it is set, is a kine binary for Linux: the server runs
	// in the container named, and reaches the database by inside, the
	// address of its input in the network of the containers.
	linux     string
	container string
	inside    string

	mu     sync.Mutex
	cmd    *exec.Cmd
	exited chan struct{}
}

// endpoint is where the clients of the kine connect.
func (k *kine) endpoint() string {
	return k.listen
}

// start runs the server and waits until it answers.
func (k *kine) start(t testing.TB) {
	t.Helper()
	var exited chan struct{}
	if k.linux != "" {
		exited = k.startContainer(t)
	} else {
		exited = k.startProcess(t)
	}
	k.d.mu.Lock()
	k.d.kines[k] = struct{}{}
	k.d.mu.Unlock()

	client, err := clientv3.New(clientv3.Config{Endpoints: []string{k.endpoint()}, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
	if err != nil {
		t.Fatalf("client of %s: %v", k.name, err)
	}
	defer client.Close()
	err = eventually(startLimit, func(ctx context.Context) error {
		select {
		case <-exited:
			return errors.New("the process has exited")
		default:
		}
		_, err := client.Get(ctx, "/ha/ready")
		return err
	})
	if err != nil {
		t.Fatalf("%s does not answer, its log is %s: %v", k.name, k.log, err)
	}
}

func (k *kine) startProcess(t testing.TB) chan struct{} {
	t.Helper()
	log, err := os.OpenFile(k.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	defer log.Close()
	args := append([]string{"--endpoint", k.dsn, "--listen-address", k.listen, "--metrics-bind-address", "0"}, k.args...)
	cmd := exec.Command(k.bin, args...)
	cmd.Stdout, cmd.Stderr = log, log
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s: %v", k.name, err)
	}
	exited := make(chan struct{})
	go func() {
		_ = cmd.Wait()
		close(exited)
	}()
	k.mu.Lock()
	k.cmd, k.exited = cmd, exited
	k.mu.Unlock()
	return exited
}

// startContainer runs the Linux binary in a container that listens on the
// address of the server on this machine.
func (k *kine) startContainer(t testing.TB) chan struct{} {
	t.Helper()
	run := append([]string{
		"run", "-d", "--name", k.container, "--label", "kine-ha-run=" + k.d.run, "--network", k.d.name("net"),
		"-p", k.listen + ":2379", "-v", k.linux + ":/kine:ro", linuxImage,
		"/kine", "--endpoint", k.inside, "--listen-address", "0.0.0.0:2379", "--metrics-bind-address", "0",
	}, k.args...)
	if _, err := dockerCommand(run...); err != nil {
		t.Fatalf("starting %s: %v", k.name, err)
	}
	exited := make(chan struct{})
	go func() {
		// an error is a container that is gone: it has exited as well
		_, _ = dockerCommand("wait", k.container)
		close(exited)
	}()
	k.mu.Lock()
	k.cmd, k.exited = nil, exited
	k.mu.Unlock()
	return exited
}

// signals are the names docker knows the signals of the stand by.
var signals = map[syscall.Signal]string{syscall.SIGKILL: "KILL", syscall.SIGSTOP: "STOP", syscall.SIGCONT: "CONT"}

func (k *kine) signal(sig syscall.Signal) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.linux != "" && k.exited != nil {
		// a container that has exited is not there to signal
		_, _ = dockerCommand("kill", "-s", signals[sig], k.container)
		return
	}
	if k.cmd != nil && k.cmd.Process != nil {
		// a process that has exited is not there to signal
		_ = k.cmd.Process.Signal(sig)
	}
}

// kill ends the server as kill -9 does and waits until it is gone. What a
// container has written goes to the log of the server, and the container
// is removed.
func (k *kine) kill() {
	k.signal(syscall.SIGKILL)
	k.mu.Lock()
	exited, container := k.exited, k.linux != ""
	k.exited = nil
	k.mu.Unlock()
	if exited == nil {
		return
	}
	<-exited
	if !container {
		return
	}
	if out, err := exec.Command("docker", "logs", k.container).CombinedOutput(); err == nil {
		if log, err := os.OpenFile(k.log, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644); err == nil {
			_, _ = log.Write(out)
			log.Close()
		}
	}
	// the container may be gone already
	_, _ = dockerCommand("rm", "-f", "-v", k.container)
}

// become makes the server another kine on the same address and the same
// database: the binary of the tree, or with a path the Linux binary there.
func (k *kine) become(t testing.TB, linux string) {
	t.Helper()
	k.kill()
	k.linux = linux
	k.start(t)
}

// pause stops the process where it is, resume lets it go on.
func (k *kine) pause() {
	k.signal(syscall.SIGSTOP)
}

func (k *kine) resume() {
	k.signal(syscall.SIGCONT)
}

// restart kills the process and starts it anew on the same address.
func (k *kine) restart(t testing.TB) {
	t.Helper()
	k.kill()
	k.start(t)
}

// standOptions are what a test may ask of its stand.
type standOptions struct {
	// linux are kine binaries built for Linux, an old release of kine: the
	// server with one runs in a container.
	linux [2]string
	// args are more flags of both kine servers.
	args []string
}

// stand is two kine servers of one test on a database of its own, the two
// ways to the database, and the journal of the clients.
type stand struct {
	kines  [2]*kine
	inputs [2]input
	// database is the address of the database past the proxy, for what a
	// test does in it by itself.
	database string
	// through are the addresses of the same database through the two
	// inputs: what a test does there goes the way of that kine.
	through [2]string
	journal *journal

	mu       sync.Mutex
	attempts []*attempt
}

var notInName = regexp.MustCompile(`[^a-z0-9]+`)

func newStand(t *testing.T, options standOptions) *stand {
	t.Helper()
	d := &shared
	if err := d.start(); err != nil {
		d.remove(true)
		t.Fatalf("the stand: %v", err)
	}
	d.mu.Lock()
	d.tests++
	name := fmt.Sprintf("t%d_%s", d.tests, strings.Trim(notInName.ReplaceAllString(strings.ToLower(t.Name()), "_"), "_"))
	d.mu.Unlock()
	if len(name) > 60 {
		name = name[:60]
	}
	dir := filepath.Join(d.dir, name)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	s := &stand{journal: newJournal(), database: d.dsn(d.database, name)}
	t.Cleanup(func() { s.finish(t, dir) })
	for i := range s.kines {
		s.inputs[i] = input{d: d, name: inputName(i)}
		s.inputs[i].restore(t)
		s.through[i] = d.dsn(d.inputs[i], name)
		// the sessions of a kine in the database carry its name
		own := s.through[i] + "&application_name=" + kineName(i)
		bin := d.bin
		if peer := os.Getenv(peerEnv); peer != "" && i == 0 {
			bin = peer
		}
		// the name of the process begins with the directory of the run:
		// scripts/test-ha finds by it what a run that was cut short has left
		link := filepath.Join(dir, fmt.Sprintf("kine-%d", i))
		if err := os.Symlink(bin, link); err != nil {
			t.Fatal(err)
		}
		s.kines[i] = &kine{
			d: d, name: fmt.Sprintf("kine %d", i), bin: link, listen: freeAddress(t),
			dsn: own, log: link + ".log", args: options.args,
			linux: options.linux[i], container: d.name(fmt.Sprintf("%s-kine-%d", strings.SplitN(name, "_", 2)[0], i)),
			inside: fmt.Sprintf("%s&application_name=%s", d.dsn(d.name("proxy")+":"+proxyPorts[i], name), kineName(i)),
		}
		// one after another: the first one makes the database
		s.kines[i].start(t)
	}
	return s
}

// client makes a plain client of the kine servers with the numbers given,
// for what a test does past the lock; it is closed with the test.
func (s *stand) client(t *testing.T, servers ...int) *clientv3.Client {
	t.Helper()
	var endpoints []string
	for _, server := range servers {
		endpoints = append(endpoints, s.kines[server].endpoint())
	}
	client, err := clientv3.New(clientv3.Config{Endpoints: endpoints, DialTimeout: 5 * time.Second, Logger: zap.NewNop()})
	if err != nil {
		t.Fatalf("client of kine %v: %v", servers, err)
	}
	t.Cleanup(func() { client.Close() })
	return client
}

// last returns the last event of the attempt of the kind so far.
func (s *stand) last(a *attempt, k kind) (event, bool) {
	events, _ := s.journal.read()
	for _, e := range slices.Backward(events) {
		if e.who == a.who && e.kind == k {
			return e, true
		}
	}
	return event{}, false
}

// finish ends the clients and the servers of the test, and has the journal
// checked: no test of the stand may end with two holders unseen.
func (s *stand) finish(t *testing.T, dir string) {
	s.mu.Lock()
	attempts := s.attempts
	s.mu.Unlock()
	for _, a := range attempts {
		a.kill()
		<-a.finished
	}
	events, _ := s.journal.read()
	for _, wrong := range check(events) {
		t.Error(wrong)
	}
	for i, k := range s.kines {
		if k == nil {
			continue
		}
		k.kill()
		k.d.mu.Lock()
		delete(k.d.kines, k)
		k.d.mu.Unlock()
		s.inputs[i].restore(t)
	}
	if !t.Failed() {
		os.RemoveAll(dir)
		return
	}
	shared.mu.Lock()
	shared.failures = true
	shared.mu.Unlock()
	t.Logf("the logs of the kine servers are in %s; the journal:\n%s", dir, printed(events))
}

// freeAddress returns an address nobody listens on at the moment.
func freeAddress(t testing.TB) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	return listener.Addr().String()
}

// printed is the journal for a failure message, the times from its start.
func printed(events []event) string {
	var out strings.Builder
	for _, e := range events {
		// events[0] is there: the loop has an event
		fmt.Fprintf(&out, "+%-14s %-6s %-14s rev %-6d %s\n", e.at.Sub(events[0].at).Round(time.Millisecond), e.who, e.kind, e.rev, e.note)
	}
	return out.String()
}

// wait returns the first event of the attempt of one of the kinds, and
// fails the test when none has come within the limit.
func (s *stand) wait(t *testing.T, a *attempt, limit time.Duration, kinds ...kind) event {
	t.Helper()
	e, came := s.waitFor(a, limit, kinds...)
	if !came {
		events, _ := s.journal.read()
		t.Fatalf("%s has not said any of %v in %s; the journal:\n%s", a.who, kinds, limit, printed(events))
	}
	return e
}

// waitFor returns the first event of the attempt of one of the kinds, or
// false when none has come within the limit.
func (s *stand) waitFor(a *attempt, limit time.Duration, kinds ...kind) (event, bool) {
	timeout := time.After(limit)
	for {
		events, changed := s.journal.read()
		for _, e := range events {
			if e.who == a.who && slices.Contains(kinds, e.kind) {
				return e, true
			}
		}
		select {
		case <-changed:
		case <-timeout:
			return event{}, false
		}
	}
}

// said tells whether the attempt has said the kind so far.
func (s *stand) said(a *attempt, k kind) (event, bool) {
	events, _ := s.journal.read()
	for _, e := range events {
		if e.who == a.who && e.kind == k {
			return e, true
		}
	}
	return event{}, false
}

// nextHolder returns the attempt that takes the lock next, or nil when the
// context is done before that.
func (s *stand) nextHolder(ctx context.Context) *attempt {
	events, changed := s.journal.read()
	for seen := len(events); ; seen = len(events) {
		select {
		case <-changed:
		case <-ctx.Done():
			return nil
		}
		events, changed = s.journal.read()
		for _, e := range events[seen:] {
			if e.kind != acquired {
				continue
			}
			return s.attemptOf(e.who)
		}
	}
}

func (s *stand) attemptOf(who string) *attempt {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, a := range s.attempts {
		if a.who == who {
			return a
		}
	}
	return nil
}
