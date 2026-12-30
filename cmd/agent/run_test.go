package main

import (
	"compress/gzip"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/rest"

	v1 "github.com/costnative/kubernetes-agent/api/v1"
	"github.com/costnative/kubernetes-agent/internal/collector"
	"github.com/costnative/kubernetes-agent/internal/config"
	"github.com/costnative/kubernetes-agent/internal/metrics"
	"github.com/costnative/kubernetes-agent/internal/reporter"
	"github.com/costnative/kubernetes-agent/internal/storage"
)

// tokenFile is a file holding token, as the chart mounts the cluster token's Secret.
func tokenFile(t *testing.T, token string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	writeToken(t, path, token)
	return path
}

// validEnv sets a configuration config.Load accepts, so each test changes only what it is about.
func validEnv(t *testing.T, dataDir string) {
	t.Helper()
	t.Setenv("COSTNATIVE_CLUSTER_TOKEN_FILE", tokenFile(t, "cf_org_test"))
	t.Setenv("COSTNATIVE_DATA_DIR", dataDir)
	t.Setenv("COSTNATIVE_BASE_URL", acceptingReceiver(t))
	t.Setenv("COSTNATIVE_POLLING_INTERVAL", "")
	t.Setenv("COSTNATIVE_KUBELET_ADDRESS_TYPES", "")
	t.Setenv("COSTNATIVE_KUBELET_INSECURE_SKIP_VERIFY", "")
	t.Setenv("COSTNATIVE_PROXY_URL", "")
	t.Setenv("COSTNATIVE_KUBELET_SERVICE_ACCOUNT", "costnative-agent-kubelet")
	t.Setenv("COSTNATIVE_NAMESPACE", "costnative")
	t.Setenv("COSTNATIVE_METRICS_PORT", strconv.Itoa(heldPort(t)))
	t.Setenv("COSTNATIVE_LOG_LEVEL", "error")
	t.Setenv("COSTNATIVE_LOG_FORMAT", "json")
	// Outside a pod these are unset; clearing them keeps run hermetic when the tests run in one.
	t.Setenv("KUBERNETES_SERVICE_HOST", "")
	t.Setenv("KUBERNETES_SERVICE_PORT", "")
}

// heldPort returns a loopback port this test keeps listening on, so the agent's health server
// never exposes anything while run is under test.
func heldPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = l.Close() })
	return l.Addr().(*net.TCPAddr).Port
}

func TestRun_StartupFailures(t *testing.T) {
	cases := []struct {
		name    string
		setup   func(t *testing.T)
		wantErr []string
	}{
		{
			name: "missing token",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
				t.Setenv("COSTNATIVE_CLUSTER_TOKEN_FILE", "")
			},
			wantErr: []string{"configuration:", "COSTNATIVE_CLUSTER_TOKEN_FILE is required"},
		},
		{
			name: "invalid polling interval",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
				t.Setenv("COSTNATIVE_POLLING_INTERVAL", "7")
			},
			wantErr: []string{"configuration:", "COSTNATIVE_POLLING_INTERVAL"},
		},
		{
			name: "data directory is a file",
			setup: func(t *testing.T) {
				path := filepath.Join(t.TempDir(), "not-a-dir")
				if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
					t.Fatal(err)
				}
				validEnv(t, path)
			},
			wantErr: []string{"is not writable"},
		},
		{
			name: "instance id cannot be read",
			setup: func(t *testing.T) {
				dir := t.TempDir()
				if err := os.Mkdir(filepath.Join(dir, "instance-id"), 0o700); err != nil {
					t.Fatal(err)
				}
				validEnv(t, dir)
			},
			wantErr: []string{"reading", "instance-id"},
		},
		{
			name: "kept cluster id cannot be read",
			setup: func(t *testing.T) {
				dir := t.TempDir()
				if err := os.Mkdir(filepath.Join(dir, "cluster-id"), 0o700); err != nil {
					t.Fatal(err)
				}
				validEnv(t, dir)
			},
			wantErr: []string{"reading", "cluster-id"},
		},
		{
			name: "not running in a cluster",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
			},
			wantErr: []string{"in-cluster configuration:"},
		},
		{
			name: "token refused",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
				t.Setenv("COSTNATIVE_BASE_URL", tokenReceiver(t, http.StatusUnauthorized,
					`{"title":"Authentication Error","detail":"The API token is invalid, expired or revoked","code":"UNAUTHORIZED","retryable":false}`))
			},
			wantErr: []string{"the Costnative API refused the token", "401", "invalid, expired or revoked", "the token is not valid"},
		},
		{
			name: "token lacks the capability",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
				t.Setenv("COSTNATIVE_BASE_URL", tokenReceiver(t, http.StatusForbidden,
					`{"title":"Forbidden","detail":"API tokens are not included in the Free plan","code":"FORBIDDEN","retryable":false}`))
			},
			wantErr: []string{"the Costnative API refused the token", "403", "not included in the Free plan", "New token"},
		},
		{
			name: "organization token",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
				t.Setenv("COSTNATIVE_BASE_URL", tokenReceiver(t, http.StatusOK,
					`{"tokenType":"organization","tokenName":"ci","capabilities":["reportKubernetesUsage"]}`))
			},
			wantErr: []string{`the API token "ci" is not a cluster token`, "Add", "New token", "clusterToken"},
		},
		{
			name: "workspace token",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
				t.Setenv("COSTNATIVE_BASE_URL", tokenReceiver(t, http.StatusOK,
					`{"tokenType":"workspace","tokenName":"ws","capabilities":["viewCosts"]}`))
			},
			wantErr: []string{`the API token "ws" is not a cluster token`},
		},
		{
			name: "deleted cluster's token",
			setup: func(t *testing.T) {
				validEnv(t, t.TempDir())
				t.Setenv("COSTNATIVE_BASE_URL", tokenReceiver(t, http.StatusOK,
					`{"tokenType":"cluster","tokenName":"old-cluster","capabilities":["reportKubernetesUsage"],"clusterId":null}`))
			},
			wantErr: []string{`the cluster the API token "old-cluster" belongs to was deleted`, "add the cluster again"},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tc.setup(t)
			err := run(t.Context())
			if err == nil {
				t.Fatal("run succeeded; want a startup error")
			}
			for _, want := range tc.wantErr {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("error %q does not mention %q", err, want)
				}
			}
			if strings.Contains(err.Error(), "cf_org_test") {
				t.Errorf("error %q discloses the token", err)
			}
		})
	}
}

func TestRun_NotInClusterLeavesTheInstanceIDAndBuffer(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	if err := run(t.Context()); !errors.Is(err, rest.ErrNotInCluster) {
		t.Fatalf("err = %v, want rest.ErrNotInCluster wrapped", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "instance-id")); err != nil {
		t.Errorf("the instance id must be created before the cluster is reached: %v", err)
	}
	if fi, err := os.Stat(filepath.Join(dir, "buffer")); err != nil || !fi.IsDir() {
		t.Errorf("the buffer directory must be prepared at start: %v", err)
	}
}

func TestRun_ReportsAKubernetesClientItCannotBuild(t *testing.T) {
	validEnv(t, t.TempDir())
	original := inClusterConfig
	t.Cleanup(func() { inClusterConfig = original })
	inClusterConfig = func() (*rest.Config, error) {
		return &rest.Config{
			Host:            "https://10.0.0.1:443",
			TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(t.TempDir(), "missing-ca.crt")},
		}, nil
	}
	err := run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "kubernetes client:") || !strings.Contains(err.Error(), "missing-ca.crt") {
		t.Fatalf("err = %v, want the kubernetes client failure naming the unreadable CA", err)
	}
}

// stubCluster points run at a Kubernetes API served by the test instead of the pod's own.
func stubCluster(t *testing.T, apiURL string) {
	t.Helper()
	original := inClusterConfig
	t.Cleanup(func() { inClusterConfig = original })
	inClusterConfig = func() (*rest.Config, error) { return &rest.Config{Host: apiURL}, nil }
}

// fakeKubernetes serves an empty cluster: its version, node, pod, namespace, volume and storage class
// lists with no items, and watches held open until the client leaves. With answer false every request hangs
// instead, as an API server the agent cannot list from does.
func fakeKubernetes(t *testing.T, answer bool) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !answer {
			<-r.Context().Done()
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/version" {
			_, _ = w.Write([]byte(`{"major":"1","minor":"34","gitVersion":"v1.34.2-eks-595af52"}`))
			return
		}
		if r.URL.Query().Get("watch") == "true" {
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-r.Context().Done()
			return
		}
		kind, apiVersion := map[string]string{
			"/api/v1/nodes": "NodeList", "/api/v1/pods": "PodList", "/api/v1/namespaces": "NamespaceList",
			"/api/v1/persistentvolumes": "PersistentVolumeList", "/apis/storage.k8s.io/v1/storageclasses": "StorageClassList",
		}[r.URL.Path], "v1"
		if kind == "StorageClassList" {
			apiVersion = "storage.k8s.io/v1"
		}
		if kind == "" {
			t.Errorf("fake Kubernetes API: unexpected request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprintf(w, `{"kind":%q,"apiVersion":%q,"metadata":{"resourceVersion":"1"},"items":[]}`, kind, apiVersion)
	}))
	t.Cleanup(func() {
		srv.CloseClientConnections()
		srv.Close()
	})
	return srv.URL
}

// agentToken is GET /v1/me for the token the chart asks for: the cluster token of test-cluster,
// carrying only reportKubernetesUsage.
const agentToken = `{"organizationId":"org_1","tokenType":"cluster","tokenName":"test-cluster","capabilities":["reportKubernetesUsage"],"clusterId":"test-cluster"}`

// writeStored answers a report as the API does once it has stored it. The agent keeps a report any
// other answer comes back for.
func writeStored(w http.ResponseWriter) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_, _ = w.Write([]byte(`{"id":"kr_1","cluster_id":"test-cluster","status":"accepted"}`))
}

// acceptingReceiver stands in for the Costnative API, so no test reaches the real one: it describes
// the agent's token and accepts every report.
func acceptingReceiver(t *testing.T) string {
	t.Helper()
	return tokenReceiver(t, http.StatusOK, agentToken)
}

// tokenReceiver answers GET /v1/me with status and body, and accepts every report.
func tokenReceiver(t *testing.T, status int, body string) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/me" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
			return
		}
		writeStored(w)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// healthPort binds a port for the agent's health server, points COSTNATIVE_METRICS_PORT at it, and
// hands run that listener, so nothing else can bind the port between this call and run serving on
// it. It binds 127.0.0.1, where the readiness probes connect, not every interface as run asks: on
// macOS a listener on every interface leaves 127.0.0.1 on that port free for another process, whose
// listener then takes the probes.
func healthPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	addr := net.JoinHostPort("", strconv.Itoa(port))
	t.Setenv("COSTNATIVE_METRICS_PORT", strconv.Itoa(port))
	original := listen
	t.Cleanup(func() {
		listen = original
		_ = l.Close()
	})
	listen = func(network, address string) (net.Listener, error) {
		if network != "tcp" || address != addr {
			return nil, fmt.Errorf("listen %s %s, want the reserved tcp %s", network, address, addr)
		}
		return l, nil
	}
	return port
}

func TestRun_ReportsInformersThatCannotSync(t *testing.T) {
	validEnv(t, t.TempDir())
	stubCluster(t, fakeKubernetes(t, false))
	ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancel()

	err := run(ctx)
	if err == nil || !strings.Contains(err.Error(), "node and pod informers did not sync") {
		t.Fatalf("err = %v, want the informer sync failure", err)
	}
}

// probe is the readiness probes' client. Its timeout keeps one probe the agent never answers from
// outlasting the probing loops' deadline: without it, a probe stuck on a connection nothing serves
// waits until the test binary's own timeout.
var probe = &http.Client{Timeout: 2 * time.Second}

// startLogged runs the agent with warnings logged, waits until it reports ready, stops it, and
// returns what it wrote to stderr, where its logger writes.
func startLogged(t *testing.T) string {
	t.Helper()
	return startLoggedAt(t, "warn")
}

// startLoggedAt is startLogged at another log level.
func startLoggedAt(t *testing.T, level string) string {
	t.Helper()
	port := healthPort(t)
	t.Setenv("COSTNATIVE_LOG_LEVEL", level)
	stubCluster(t, fakeKubernetes(t, true))

	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	stderr := os.Stderr
	os.Stderr = w
	t.Cleanup(func() { os.Stderr = stderr })
	logged := make(chan string, 1)
	go func() {
		out, _ := io.ReadAll(r)
		logged <- string(out)
	}()

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	readyz := fmt.Sprintf("http://127.0.0.1:%d/readyz", port)
	deadline := time.Now().Add(10 * time.Second)
	for ready := false; !ready; {
		if resp, err := probe.Get(readyz); err == nil {
			ready = resp.StatusCode == http.StatusOK
			_ = resp.Body.Close()
		}
		if !ready && time.Now().After(deadline) {
			cancel()
			err := <-done
			os.Stderr = stderr
			_ = w.Close()
			t.Fatalf("the agent never became ready; run returned %v; it logged:\n%s", err, <-logged)
		}
		if !ready {
			time.Sleep(20 * time.Millisecond)
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run = %v, want nil after its context ends", err)
	}
	os.Stderr = stderr
	_ = w.Close()
	return <-logged
}

// The chart needs no cluster id: the agent reads it from its cluster token.
func TestRun_LearnsItsClusterFromTheToken(t *testing.T) {
	validEnv(t, t.TempDir())

	log := startLoggedAt(t, "info")
	if !strings.Contains(log, "reporting for cluster") || !strings.Contains(log, `"cluster_id":"test-cluster"`) {
		t.Fatalf("the agent did not take its cluster from the token:\n%s", log)
	}
}

// persistedClusterID is the cluster id the agent kept on its volume, or "" when it kept none.
func persistedClusterID(t *testing.T, dataDir string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(dataDir, "cluster-id"))
	if errors.Is(err, os.ErrNotExist) {
		return ""
	}
	if err != nil {
		t.Fatal(err)
	}
	return strings.TrimSpace(string(data))
}

// unreachableAPI returns the address of an API every connection to fails at once. It keeps its port
// until the test ends: a closed port is free for the next listener, which Linux now and then makes
// the agent's own health port, where the token check then waits unanswered until the test gives up.
func unreachableAPI(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	accepting := make(chan struct{})
	go func() {
		defer close(accepting)
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			_ = conn.Close()
		}
	}()
	t.Cleanup(func() {
		_ = l.Close()
		<-accepting
	})
	return "http://" + l.Addr().String()
}

func TestUnreachableAPI_KeepsItsPortAndFailsEveryRequestAtOnce(t *testing.T) {
	api := unreachableAPI(t)
	if l, err := net.Listen("tcp", strings.TrimPrefix(api, "http://")); err == nil {
		_ = l.Close()
		t.Fatalf("a later listener took %s, so a start meant to be offline can reach it", api)
	}
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Get(api + "/v1/me")
	if err == nil {
		_ = resp.Body.Close()
		t.Fatalf("GET %s/v1/me answered %d, want a network error", api, resp.StatusCode)
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		t.Fatalf("GET %s/v1/me timed out, want it to fail at once: %v", api, err)
	}
}

// run's health server goroutine can outlive run, so run reads the listen seam before starting it:
// a test restores the seam once run returns, and a read in the goroutine races that write.
func TestRun_ReadsTheListenSeamBeforeItReturns(t *testing.T) {
	validEnv(t, t.TempDir())
	originalConfig, originalListen := inClusterConfig, listen
	t.Cleanup(func() { inClusterConfig, listen = originalConfig, originalListen })
	inClusterConfig = func() (*rest.Config, error) { return nil, errors.New("not in a pod") }
	bound := make(chan struct{}, 2)
	stub := func(string, string) (net.Listener, error) {
		bound <- struct{}{}
		return nil, errors.New("no port in this test")
	}
	listen = stub

	if err := run(t.Context()); err == nil || !strings.Contains(err.Error(), "not in a pod") {
		t.Fatalf("err = %v, want the in-cluster configuration failure", err)
	}
	// The write a test's cleanup makes, before anything orders it after the health server's bind.
	listen = stub
	select {
	case <-bound:
	case <-time.After(5 * time.Second):
		t.Fatal("the health server never bound its port")
	}
}

// The cluster the token named is kept on the volume, so a restart while the API is unreachable
// reports for the same cluster instead of exiting until the API answers.
func TestRun_KeepsTheTokensClusterAndStartsOfflineWithIt(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	startLoggedAt(t, "info")
	if got := persistedClusterID(t, dir); got != "test-cluster" {
		t.Fatalf("persisted cluster id = %q, want the token's test-cluster", got)
	}

	t.Setenv("COSTNATIVE_BASE_URL", unreachableAPI(t))
	log := startLoggedAt(t, "info")
	if !strings.Contains(log, "could not check the API token at start") || !strings.Contains(log, `"cluster_id":"test-cluster"`) {
		t.Fatalf("the agent did not start offline for the cluster it kept:\n%s", log)
	}
}

// The token's answer wins over what the volume kept: a token for another cluster moves the agent
// to that cluster, and the next offline start uses it.
func TestRun_ReplacesAKeptClusterTheTokenNoLongerNames(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "cluster-id"), []byte("old-cluster\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	log := startLoggedAt(t, "info")
	if !strings.Contains(log, `"cluster_id":"test-cluster"`) || strings.Contains(log, `"cluster_id":"old-cluster"`) {
		t.Fatalf("the agent did not report for the token's cluster:\n%s", log)
	}
	if got := persistedClusterID(t, dir); got != "test-cluster" {
		t.Fatalf("persisted cluster id = %q, want it replaced by the token's test-cluster", got)
	}
}

// Keeping the cluster only spares a later offline start, so failing to keep it is no reason to
// stop reporting.
func TestRun_StartsWhenItCannotKeepTheTokensCluster(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	if err := os.Mkdir(filepath.Join(dir, "buffer"), 0o700); err != nil {
		t.Fatal(err)
	}
	for name, content := range map[string]string{"instance-id": "kept-id\n", "cluster-id": "old-cluster\n"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o700) })

	log := startLogged(t)
	if !strings.Contains(log, "keeping the token's cluster failed") {
		t.Fatalf("the agent did not warn that it could not keep its cluster:\n%s", log)
	}
}

// An API that does not answer at start is asked again, so a cluster whose egress comes up late still
// starts and collects from its first poll.
func TestRun_StartsWhenTheTokenCannotBeChecked(t *testing.T) {
	validEnv(t, t.TempDir())
	t.Setenv("COSTNATIVE_BASE_URL", tokenReceiver(t, http.StatusServiceUnavailable, `{"title":"Service Unavailable"}`))

	log := startLogged(t)
	if !strings.Contains(log, "could not read the cluster from the API token at start") || !strings.Contains(log, "Service Unavailable") {
		t.Fatalf("the agent did not warn that it could not read its cluster:\n%s", log)
	}
}

// A proxy's 403 says nothing about the token, so the agent starts and leaves it to the sender.
func TestRun_StartsWhenAProxyRefusesTheTokenCheck(t *testing.T) {
	validEnv(t, t.TempDir())
	t.Setenv("COSTNATIVE_BASE_URL", tokenReceiver(t, http.StatusForbidden, `<html>Sign in to the proxy</html>`))

	log := startLogged(t)
	if !strings.Contains(log, "could not read the cluster from the API token at start") || !strings.Contains(log, "Sign in to the proxy") {
		t.Fatalf("the agent did not start past the proxy's refusal:\n%s", log)
	}
}

// A mounted Secret changes its file under a running pod, so a rotated token needs no restart.
func TestAgent_SendsTheTokenTheFileHoldsNow(t *testing.T) {
	validEnv(t, t.TempDir())
	path := filepath.Join(t.TempDir(), "token")
	writeToken(t, path, "cf_org_old")
	t.Setenv("COSTNATIVE_CLUSTER_TOKEN_FILE", path)
	cfg, err := config.Load()
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer cf_org_new" {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		writeStored(w)
	}))
	defer srv.Close()
	endpoint, _ := url.Parse(srv.URL)
	client := reporter.NewClient(endpoint, cfg.ReadToken, "test", nil, nil)

	if res := client.Send(t.Context(), []byte("x")); res.Outcome != reporter.Unauthorized {
		t.Fatalf("the old token's send = %+v, want refused", res)
	}
	writeToken(t, path, "cf_org_new")
	if res := client.Send(t.Context(), []byte("x")); res.Outcome != reporter.Accepted {
		t.Fatalf("the send after the swap = %+v, want accepted", res)
	}
}

func TestRun_StopsCleanlyWhenItsContextEnds(t *testing.T) {
	validEnv(t, t.TempDir())
	port := healthPort(t)
	stubCluster(t, fakeKubernetes(t, true))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()

	readyz := fmt.Sprintf("http://127.0.0.1:%d/readyz", port)
	deadline := time.Now().Add(10 * time.Second)
	for ready := false; !ready; {
		if resp, err := probe.Get(readyz); err == nil {
			ready = resp.StatusCode == http.StatusOK
			_ = resp.Body.Close()
		}
		if !ready && time.Now().After(deadline) {
			cancel()
			t.Fatalf("the agent never became ready; run returned %v", <-done)
		}
		if !ready {
			time.Sleep(20 * time.Millisecond)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run = %v, want nil after its context ends", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("run did not return after its context ended")
	}
}

// The port a test chooses for the agent's health server stays bound until run serves on it. A port
// chosen and released again was once taken by the fake Kubernetes API's httptest server, which
// binds an ephemeral port next: the agent's bind failed and its readiness probes reached the fake.
// The address the probes dial is what stays reserved: on macOS a listener on every interface leaves
// 127.0.0.1 on the same port free to bind, and the more specific listener then takes every
// connection to it, so a probe once hung for thirty minutes on another process's socket.
func TestRun_HealthPortStaysReservedUntilRunBindsIt(t *testing.T) {
	port := healthPort(t)
	if l, err := net.Listen("tcp", net.JoinHostPort("127.0.0.1", strconv.Itoa(port))); err == nil {
		_ = l.Close()
		t.Fatalf("127.0.0.1:%d, where the readiness probes connect, was free for another listener before run bound it", port)
	}
}

func TestRun_ReportsAHealthPortItCannotBind(t *testing.T) {
	validEnv(t, t.TempDir())
	taken, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = taken.Close() })
	t.Setenv("COSTNATIVE_METRICS_PORT", strconv.Itoa(taken.Addr().(*net.TCPAddr).Port))
	stubCluster(t, fakeKubernetes(t, true))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	err = run(ctx)
	if err == nil || !strings.Contains(err.Error(), "serving health and metrics on") {
		t.Fatalf("err = %v, want the health server's bind failure", err)
	}
}

func TestNewLogger(t *testing.T) {
	if _, err := newLogger("verbose", "json"); err == nil || !strings.Contains(err.Error(), `log level "verbose"`) {
		t.Fatalf("err = %v, want the invalid level named", err)
	}
	for _, tc := range []struct {
		level, format string
		enabled       zapcore.Level
		disabled      zapcore.Level
	}{
		{"warn", "json", zapcore.WarnLevel, zapcore.InfoLevel},
		{"debug", "console", zapcore.DebugLevel, zapcore.DebugLevel - 1},
	} {
		logger, err := newLogger(tc.level, tc.format)
		if err != nil {
			t.Fatalf("%s/%s: %v", tc.level, tc.format, err)
		}
		if !logger.Core().Enabled(tc.enabled) || logger.Core().Enabled(tc.disabled) {
			t.Errorf("%s/%s: level gate is wrong", tc.level, tc.format)
		}
	}
}

func kubeletServer(t *testing.T, body string) (*httptest.Server, *atomic.Value) {
	t.Helper()
	var auth atomic.Value
	auth.Store("")
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization"))
		if r.URL.Path != "/metrics/resource" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(srv.Close)
	return srv, &auth
}

func certPEM(srv *httptest.Server) []byte {
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw})
}

// otherCA is a CA that did not sign the httptest certificate, which every httptest server shares.
func otherCA(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "other cluster CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// recentHour is a whole hour within the buffer's age cap, which runs on the real clock.
func recentHour() time.Time { return time.Now().UTC().Truncate(time.Hour).Add(-6 * time.Hour) }

func TestKubeletHTTPClient_VerifiesAgainstTheClusterCAUnlessSkipped(t *testing.T) {
	srv, auth := kubeletServer(t, "")

	get := func(client *http.Client) error {
		resp, err := client.Get(srv.URL + "/metrics/resource")
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		return nil
	}

	clock := &fakeClock{t: time.Date(2026, 11, 4, 9, 0, 0, 0, time.UTC)}
	api := &tokenAPI{now: clock.now}
	clientset := fake.NewClientset()
	clientset.PrependReactor("create", "serviceaccounts", api.react)
	token := newKubeletToken(clientset, "costnative", "costnative-agent-kubelet", clock.now)

	trusted := &rest.Config{Host: srv.URL, BearerToken: "sa-token", TLSClientConfig: rest.TLSClientConfig{CAData: certPEM(srv)}}
	client, err := kubeletHTTPClient(trusted, false, token)
	if err != nil {
		t.Fatal(err)
	}
	if err := get(client); err != nil {
		t.Fatalf("a kubelet signed by the cluster CA was refused: %v", err)
	}
	if got := auth.Load(); got != "Bearer metrics-token-1" {
		t.Fatalf("Authorization = %q, want the metrics token", got)
	}

	untrusted := &rest.Config{Host: srv.URL, BearerToken: "sa-token", TLSClientConfig: rest.TLSClientConfig{CAData: otherCA(t)}}
	client, err = kubeletHTTPClient(untrusted, false, token)
	if err != nil {
		t.Fatal(err)
	}
	var unknown x509.UnknownAuthorityError
	if err := get(client); !errors.As(err, &unknown) {
		t.Fatalf("err = %v, want an unknown-authority failure for a kubelet the cluster CA did not sign", err)
	}

	auth.Store("")
	client, err = kubeletHTTPClient(untrusted, true, token)
	if err != nil {
		t.Fatal(err)
	}
	if err := get(client); err != nil {
		t.Fatalf("skipVerify must accept a self-signed kubelet: %v", err)
	}
	if got := auth.Load(); got != "Bearer metrics-token-1" {
		t.Fatalf("Authorization = %q after skipVerify, want the metrics token kept", got)
	}
	if untrusted.Insecure || untrusted.CAData == nil {
		t.Fatal("kubeletHTTPClient must not modify the caller's rest.Config")
	}
}

func TestKubeletHTTPClient_ReportsAnUnreadableCA(t *testing.T) {
	cfg := &rest.Config{Host: "https://127.0.0.1:1", TLSClientConfig: rest.TLSClientConfig{CAFile: filepath.Join(t.TempDir(), "missing-ca.crt")}}
	token := newKubeletToken(fake.NewClientset(), "costnative", "costnative-agent-kubelet", time.Now)
	if _, err := kubeletHTTPClient(cfg, false, token); err == nil || !strings.Contains(err.Error(), "kubelet transport") {
		t.Fatalf("err = %v, want a kubelet transport error", err)
	}
	if _, err := kubeletHTTPClient(cfg, true, token); err != nil {
		t.Fatalf("skipVerify ignores the CA file, so it must not fail: %v", err)
	}
}

const kubeletMetrics = `# TYPE container_cpu_usage_seconds_total counter
container_cpu_usage_seconds_total{container="web",namespace="shop",pod="web-1"} 12.5 1790000000000
# TYPE container_memory_working_set_bytes gauge
container_memory_working_set_bytes{container="web",namespace="shop",pod="web-1"} 1.048576e+06 1790000000000
`

func TestCollectFunc_JoinsNodesPodsAndKubeletUsage(t *testing.T) {
	srv, _ := kubeletServer(t, kubeletMetrics)
	host, port, err := net.SplitHostPort(strings.TrimPrefix(srv.URL, "https://"))
	if err != nil {
		t.Fatal(err)
	}
	p, _ := strconv.Atoi(port)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: "node-b", Labels: map[string]string{"node.kubernetes.io/instance-type": "cx22"}},
		Status: corev1.NodeStatus{
			Addresses:       []corev1.NodeAddress{{Type: corev1.NodeInternalIP, Address: host}},
			DaemonEndpoints: corev1.NodeDaemonEndpoints{KubeletEndpoint: corev1.DaemonEndpoint{Port: int32(p)}},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "shop", Name: "web-1"},
		Spec:       corev1.PodSpec{NodeName: "node-b", Containers: []corev1.Container{{Name: "web"}}},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning},
	}
	client := fake.NewClientset(node, pod, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "node-a"}})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	cfg := &config.Config{KubeletAddressTypes: config.DefaultKubeletAddressTypes}
	metadata := collector.NewMetadata(client, cfg, zap.NewNop())
	if err := metadata.Start(ctx); err != nil {
		t.Fatal(err)
	}
	kubelet := collector.NewKubeletCollector(srv.Client(), []corev1.NodeAddressType{corev1.NodeInternalIP}, 0, zap.NewNop())

	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	obs, err := collectFunc(metadata, kubelet, func() string { return "v1.34.2-eks-595af52" })(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	if !obs.Time.Equal(now) {
		t.Errorf("time = %s, want the poll time", obs.Time)
	}
	if obs.KubernetesVersion != "v1.34.2-eks-595af52" {
		t.Errorf("kubernetes version = %q, want the one last read", obs.KubernetesVersion)
	}
	if len(obs.Nodes) != 2 || obs.Nodes[0].Name != "node-a" || obs.Nodes[1].Name != "node-b" || obs.Nodes[1].InstanceType != "cx22" {
		t.Errorf("nodes = %+v, want both nodes converted in name order", obs.Nodes)
	}
	if len(obs.Pods) != 1 || obs.Pods[0].Name != "web-1" || obs.Pods[0].Node != "node-b" {
		t.Errorf("pods = %+v", obs.Pods)
	}
	u, ok := obs.Usage[collector.ContainerKey{Namespace: "shop", Pod: "web-1", Container: "web"}]
	if !ok || u.MemoryBytes != 1<<20 {
		t.Errorf("usage = %+v %v, want the kubelet's working set for the scraped container", u, ok)
	}
}

// fakeSender records report bodies and answers with a fixed outcome.
type fakeSender struct {
	mu      sync.Mutex
	outcome reporter.Outcome
	reports []v1.Report
}

func (f *fakeSender) Send(_ context.Context, body []byte) reporter.Result {
	zr, err := gzip.NewReader(strings.NewReader(string(body)))
	if err != nil {
		return reporter.Result{Outcome: reporter.Rejected, Message: err.Error()}
	}
	var r v1.Report
	if err := json.NewDecoder(zr).Decode(&r); err != nil {
		return reporter.Result{Outcome: reporter.Rejected, Message: err.Error()}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reports = append(f.reports, r)
	return reporter.Result{Outcome: f.outcome, Status: http.StatusAccepted}
}

func (f *fakeSender) sent() []v1.Report {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.reports)
}

func newTestAgent(t *testing.T, client *fakeSender, now time.Time) (*agent, *observer.ObservedLogs) {
	t.Helper()
	return testAgentAt(t, t.TempDir(), client, now)
}

// testAgentAt builds an agent on dir, so a second one on the same dir is the first restarted.
func testAgentAt(t *testing.T, dir string, client *fakeSender, now time.Time) (*agent, *observer.ObservedLogs) {
	t.Helper()
	core, logs := observer.New(zapcore.DebugLevel)
	logger := zap.New(core)
	buffer, err := storage.Open(dir, logger)
	if err != nil {
		t.Fatal(err)
	}
	return &agent{
		interval:     time.Millisecond,
		snapshotPath: filepath.Join(dir, snapshotFile),
		aggregator:   collector.NewAggregator("test-cluster", "test", "instance", 10*time.Second, now),
		buffer:       buffer,
		sender:       reporter.NewSender(buffer, client, logger),
		now:          func() time.Time { return now },
		ready:        new(atomic.Bool),
		logger:       logger,
		lastSuccess:  new(atomic.Int64),
	}, logs
}

func TestAgent_PollFailureKeepsTheAgentUnready(t *testing.T) {
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	a, logs := newTestAgent(t, &fakeSender{}, now)
	a.collect = func(context.Context, time.Time) (collector.Observation, error) {
		return collector.Observation{}, errors.New("informer not synced")
	}

	a.poll(context.Background())
	if a.ready.Load() {
		t.Fatal("a failed poll must not mark the agent ready")
	}
	if got := logs.FilterMessage("poll failed").Len(); got != 1 {
		t.Fatalf("poll failed logged %d times, want 1", got)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	a.poll(ctx)
	if got := logs.FilterMessage("poll failed").Len(); got != 1 {
		t.Fatal("a poll failing because the agent is stopping must not be logged as a failure")
	}
}

func TestAgent_PutLogsALostWindowWhenTheBufferFails(t *testing.T) {
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	a, logs := newTestAgent(t, &fakeSender{}, now)
	if err := os.RemoveAll(filepath.Join(filepath.Dir(a.snapshotPath), "buffer")); err != nil {
		t.Fatal(err)
	}
	a.put(v1.Report{ClusterID: "test-cluster", WindowStart: now, WindowEnd: now.Add(time.Hour)})
	if got := logs.FilterMessage("buffering a closed window failed; it is lost").Len(); got != 1 {
		t.Fatalf("lost window logged %d times, want 1", got)
	}
	if logs.FilterMessage("window closed").Len() != 0 {
		t.Fatal("a window that was not buffered must not be logged as closed")
	}
}

func TestAgent_PutLogsTheUnscrapedCountsBesideNodesAndPods(t *testing.T) {
	now := recentHour()
	a, logs := newTestAgent(t, &fakeSender{}, now)
	a.put(v1.Report{ClusterID: "test-cluster", WindowStart: now, WindowEnd: now.Add(time.Hour), UnscrapedNodes: map[string]int{v1.UnscrapedTLS: 3}})
	entries := logs.FilterMessage("window closed").All()
	if len(entries) != 1 {
		t.Fatalf("window closed logged %d times, want 1", len(entries))
	}
	if got := fmt.Sprint(entries[0].ContextMap()["unscraped_nodes"]); got != "map[tls:3]" {
		t.Fatalf("unscraped_nodes = %s, want map[tls:3]", got)
	}
}

func TestAgent_PutRefusesAWindowOverTheSupportedSize(t *testing.T) {
	now := recentHour()
	window := func(nodes, pods, containers int) v1.Report {
		r := v1.Report{ClusterID: "test-cluster", WindowStart: now, WindowEnd: now.Add(time.Hour)}
		for i := range nodes {
			r.Nodes = append(r.Nodes, v1.Node{Name: fmt.Sprintf("node-%d", i)})
		}
		for i := range pods {
			r.Pods = append(r.Pods, v1.Pod{Namespace: "ns", Name: fmt.Sprintf("pod-%d", i), Node: "node-0"})
		}
		if pods > 0 {
			r.Pods[0].Containers = make([]v1.Container, containers)
		}
		return r
	}
	for _, tc := range []struct {
		name   string
		report v1.Report
		want   string
	}{
		{"too many nodes", window(v1.MaxNodes+1, 1, 1), "nodes"},
		{"too many pods", window(1, v1.MaxPods+1, 1), "pods"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, logs := newTestAgent(t, &fakeSender{}, now)
			a.put(tc.report)
			if n, _ := a.buffer.Len(); n != 0 {
				t.Fatalf("buffered = %d, want a window the API refuses whole kept out of the buffer", n)
			}
			refused := logs.FilterMessage("the cluster exceeds the size Costnative collects; this window is not sent").All()
			if len(refused) != 1 || !strings.Contains(fmt.Sprint(refused[0].ContextMap()["error"]), tc.want) {
				t.Fatalf("refusal logged as %+v, want one error naming the %s cap", refused, tc.want)
			}
			if got := testutil.ToFloat64(metrics.OverSupportedSize); got != 1 {
				t.Fatalf("over_supported_size = %v, want 1", got)
			}

			a.put(window(v1.MaxNodes, 1, v1.MaxContainersPerPod))
			if n, _ := a.buffer.Len(); n != 1 {
				t.Fatalf("buffered = %d, want a window at the caps buffered", n)
			}
			if got := testutil.ToFloat64(metrics.OverSupportedSize); got != 0 {
				t.Fatalf("over_supported_size = %v after a window that fits, want 0", got)
			}
		})
	}
}

// One pod past the container cap, as an older agent's snapshot can hold it, costs no other pod its window.
func TestAgent_SendsAWindowWithAPodPastTheContainerCap(t *testing.T) {
	windowStart := recentHour()
	big := v1.Pod{Namespace: "tenant", Name: "big", Node: "node-a"}
	for i := range v1.MaxContainersPerPod + 1 {
		big.Containers = append(big.Containers, v1.Container{Name: fmt.Sprintf("c-%03d", i)})
	}
	web := v1.Pod{Namespace: "shop", Name: "web-0", Node: "node-a", Containers: []v1.Container{{Name: "app"}}}
	data, err := json.Marshal(map[string]any{"last_sample": windowStart, "report": v1.Report{
		SchemaVersion: v1.SchemaVersion, ClusterID: "test-cluster", WindowStart: windowStart, WindowEnd: windowStart.Add(time.Hour),
		Nodes: []v1.Node{{Name: "node-a"}}, Pods: []v1.Pod{big, web},
	}})
	if err != nil {
		t.Fatal(err)
	}

	client := &fakeSender{outcome: reporter.Accepted}
	a, logs := newTestAgent(t, client, windowStart.Add(3*time.Hour))
	if err := os.WriteFile(a.snapshotPath, data, 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.collect = func(_ context.Context, at time.Time) (collector.Observation, error) {
		cancel()
		return collector.Observation{Time: at}, nil
	}
	if err := a.run(ctx); err != nil {
		t.Fatal(err)
	}

	sent := client.sent()
	if len(sent) != 1 || len(sent[0].Pods) != 2 || len(sent[0].Pods[0].Containers) != v1.MaxContainersPerPod || len(sent[0].Pods[1].Containers) != 1 {
		t.Fatalf("sent %d reports, want the window with the pod cut to %d containers and the other whole", len(sent), v1.MaxContainersPerPod)
	}
	if logs.FilterMessage("the cluster exceeds the size Costnative collects; this window is not sent").Len() != 0 || testutil.ToFloat64(metrics.OverSupportedSize) != 0 {
		t.Fatal("one pod past the container cap was taken for a cluster over the supported size")
	}
}

func TestAgent_RestoresAWindowThatClosedWhileDown(t *testing.T) {
	windowStart := recentHour()
	earlier := collector.NewAggregator("test-cluster", "old", "instance", 10*time.Second, windowStart.Add(-time.Minute))
	earlier.Observe(collector.Observation{Time: windowStart.Add(10 * time.Second), Nodes: []v1.Node{{Name: "node-a"}}})
	earlier.Observe(collector.Observation{Time: windowStart.Add(20 * time.Second), Nodes: []v1.Node{{Name: "node-a"}}})

	now := windowStart.Add(3 * time.Hour)
	client := &fakeSender{outcome: reporter.Accepted}
	a, logs := newTestAgent(t, client, now)
	if err := earlier.SaveSnapshot(a.snapshotPath); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.collect = func(_ context.Context, at time.Time) (collector.Observation, error) {
		cancel()
		return collector.Observation{Time: at}, nil
	}
	if err := a.run(ctx); err != nil {
		t.Fatal(err)
	}

	sent := client.sent()
	if len(sent) != 1 || !sent[0].WindowStart.Equal(windowStart) || sent[0].AgentVersion != "test" || sent[0].Nodes[0].Name != "node-a" {
		t.Fatalf("sent = %+v, want the restored window, stamped with this agent's version", sent)
	}
	if logs.FilterMessage("discarding the window snapshot").Len() != 0 {
		t.Fatal("a valid snapshot was discarded")
	}
	if _, err := os.Stat(a.snapshotPath); !os.IsNotExist(err) {
		t.Fatalf("the restored snapshot must be removed: %v", err)
	}
}

func TestAgent_DiscardsAnUnreadableSnapshot(t *testing.T) {
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	a, logs := newTestAgent(t, &fakeSender{outcome: reporter.Accepted}, now)
	if err := os.WriteFile(a.snapshotPath, []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	a.collect = func(_ context.Context, at time.Time) (collector.Observation, error) {
		cancel()
		return collector.Observation{Time: at}, nil
	}
	if err := a.run(ctx); err != nil {
		t.Fatal(err)
	}
	if logs.FilterMessage("discarding the window snapshot").Len() != 1 {
		t.Fatal("a corrupt snapshot must be reported and discarded")
	}
}

func TestAgent_SavesASnapshotEveryFiveMinutesAndLogsAFailure(t *testing.T) {
	start := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	a, logs := newTestAgent(t, &fakeSender{outcome: reporter.Accepted}, start)
	var calls atomic.Int64
	a.now = func() time.Time { return start.Add(time.Duration(calls.Add(1)) * snapshotEvery) }
	// The snapshot directory does not exist, so the periodic save fails and must be logged.
	a.snapshotPath = filepath.Join(t.TempDir(), "missing", snapshotFile)

	ctx, cancel := context.WithCancel(context.Background())
	var polls atomic.Int32
	a.collect = func(_ context.Context, at time.Time) (collector.Observation, error) {
		if polls.Add(1) == 3 {
			cancel()
		}
		return collector.Observation{Time: at, Nodes: []v1.Node{{Name: "node-a"}}}, nil
	}
	if err := a.run(ctx); err != nil {
		t.Fatal(err)
	}
	if logs.FilterMessage("saving the window snapshot failed").Len() == 0 {
		t.Fatal("a failed periodic snapshot was not logged")
	}
}

func TestAgent_ShutdownKeepsUnsentReportsAndReportsThem(t *testing.T) {
	now := recentHour().Add(30 * time.Minute)
	client := &fakeSender{outcome: reporter.Retry}
	a, logs := newTestAgent(t, client, now.Add(-time.Minute))
	a.aggregator.Observe(collector.Observation{Time: now.Add(-50 * time.Second), Nodes: []v1.Node{{Name: "node-a"}}})
	a.aggregator.Observe(collector.Observation{Time: now.Add(-40 * time.Second), Nodes: []v1.Node{{Name: "node-a"}}})
	a.now = func() time.Time { return now }
	// A directory that is not empty cannot be removed like a snapshot file.
	if err := os.MkdirAll(filepath.Join(a.snapshotPath, "x"), 0o700); err != nil {
		t.Fatal(err)
	}

	a.shutdown()

	if len(client.sent()) != 1 {
		t.Fatalf("sent = %d, want the open window attempted once at shutdown", len(client.sent()))
	}
	if n, _ := a.buffer.Len(); n != 1 {
		t.Fatalf("buffered = %d, want the refused-for-now report kept for the next start", n)
	}
	left := logs.FilterMessage("reports left in the buffer are sent on the next start").All()
	if len(left) != 1 || left[0].ContextMap()["buffered_reports"] != int64(1) {
		t.Fatalf("leftover warning = %+v", left)
	}
	if logs.FilterMessage("removing the window snapshot failed").Len() != 1 {
		t.Fatal("a snapshot that could not be removed was not logged")
	}
}

func TestAgent_PollBuffersTheWindowsItCloses(t *testing.T) {
	start := recentHour()
	client := &fakeSender{outcome: reporter.Accepted}
	a, _ := newTestAgent(t, client, start)
	at := start
	a.now = func() time.Time { return at }
	a.collect = func(_ context.Context, now time.Time) (collector.Observation, error) {
		return collector.Observation{Time: now, Nodes: []v1.Node{{Name: "node-a"}}}, nil
	}
	for _, offset := range []time.Duration{0, 10 * time.Second, 20 * time.Second, collector.FirstWindow + 5*time.Second} {
		at = start.Add(offset)
		a.poll(context.Background())
	}
	if !a.ready.Load() {
		t.Fatal("a successful poll must mark the agent ready")
	}
	e, ok, err := a.buffer.Oldest()
	if err != nil || !ok || !e.WindowStart.Equal(start) {
		t.Fatalf("oldest buffered = %+v %v %v, want the first window closed by the poll", e, ok, err)
	}
	if n, _ := a.buffer.Len(); n != 1 {
		t.Fatalf("buffered = %d, want exactly the closed first window", n)
	}
}

// An install closer to the hour than the first window runs has its first window ended by the
// hour, like every hourly window, and still reports as that window closes.
func TestAgent_SendsAFirstWindowTheHourEndsAsItCloses(t *testing.T) {
	// The sender holds a window by the real clock, so the window ends at the next real hour: a held
	// one would not be sent until after the hour.
	end := time.Now().UTC().Truncate(time.Hour).Add(time.Hour)
	start := end.Add(-collector.FirstWindow / 2)
	client := &fakeSender{outcome: reporter.Accepted}
	a, _ := newTestAgent(t, client, start)
	at := start
	a.now = func() time.Time { return at }
	a.collect = func(_ context.Context, now time.Time) (collector.Observation, error) {
		return collector.Observation{Time: now, Nodes: []v1.Node{{Name: "node-a"}}}, nil
	}
	for offset := time.Duration(0); offset <= collector.FirstWindow/2; offset += 10 * time.Second {
		at = start.Add(offset)
		a.poll(context.Background())
	}

	a.sender.Drain(context.Background(), false)
	sent := client.sent()
	if len(sent) != 1 || !sent[0].WindowStart.Equal(start) || !sent[0].WindowEnd.Equal(end) {
		t.Fatalf("sent %d reports, want the first window %s to %s sent as it closed",
			len(sent), start.Format(time.RFC3339), end.Format(time.RFC3339))
	}
}

func TestAgent_CrashAfterAWindowClosesNeverResendsItsPartialSnapshot(t *testing.T) {
	for _, tc := range []struct {
		name            string
		sentBeforeCrash bool
	}{
		{name: "complete window already sent", sentBeforeCrash: true},
		{name: "complete window still buffered", sentBeforeCrash: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := recentHour()
			dir := t.TempDir()
			client := &fakeSender{outcome: reporter.Accepted}
			first, _ := testAgentAt(t, dir, client, start)
			at := start
			first.now = func() time.Time { return at }
			first.collect = func(_ context.Context, now time.Time) (collector.Observation, error) {
				return collector.Observation{Time: now, Nodes: []v1.Node{{Name: "node-a"}}}, nil
			}
			pollAt := func(offset time.Duration) {
				at = start.Add(offset)
				first.poll(context.Background())
			}
			for offset := time.Duration(0); offset < collector.FirstWindow; offset += 10 * time.Second {
				pollAt(offset)
				if offset == time.Minute {
					if err := first.aggregator.SaveSnapshot(first.snapshotPath); err != nil {
						t.Fatal(err)
					}
				}
			}
			pollAt(collector.FirstWindow + 5*time.Second)
			if tc.sentBeforeCrash {
				first.sender.Drain(context.Background(), true)
			}

			restartedAt := start.Add(collector.FirstWindow + 10*time.Second)
			second, _ := testAgentAt(t, dir, client, restartedAt)
			ctx, cancel := context.WithCancel(context.Background())
			second.collect = func(_ context.Context, now time.Time) (collector.Observation, error) {
				cancel()
				return collector.Observation{Time: now}, nil
			}
			if err := second.run(ctx); err != nil {
				t.Fatal(err)
			}

			var closedWindow, resumedWindow []v1.Report
			for _, r := range client.sent() {
				switch {
				case r.WindowStart.Equal(start):
					closedWindow = append(closedWindow, r)
				case r.WindowStart.Equal(start.Add(collector.FirstWindow)):
					resumedWindow = append(resumedWindow, r)
				}
			}
			if len(closedWindow) != 1 || closedWindow[0].Nodes[0].ObservedSeconds != collector.FirstWindow.Seconds() {
				t.Fatalf("closed window sent as %+v, want it once and complete", closedWindow)
			}
			if len(resumedWindow) != 1 || resumedWindow[0].Nodes[0].ObservedSeconds != 5 {
				t.Fatalf("next window sent as %+v, want the seconds observed before the crash kept", resumedWindow)
			}
		})
	}
}

// A crash after a closing window is buffered but before its snapshot is replaced leaves the
// window's partial snapshot behind. The restart must not buffer it over the complete report.
func TestAgent_CrashBeforeTheSnapshotIsReplacedKeepsTheBufferedWindow(t *testing.T) {
	start := recentHour()
	dir := t.TempDir()
	client := &fakeSender{outcome: reporter.Accepted}
	first, _ := testAgentAt(t, dir, client, start)
	observe := func(offset time.Duration) []v1.Report {
		return first.aggregator.Observe(collector.Observation{Time: start.Add(offset), Nodes: []v1.Node{{Name: "node-a"}}})
	}
	for offset := time.Duration(0); offset < collector.FirstWindow; offset += 10 * time.Second {
		observe(offset)
		if offset == time.Minute {
			if err := first.aggregator.SaveSnapshot(first.snapshotPath); err != nil {
				t.Fatal(err)
			}
		}
	}
	// The poll that closes the window, cut off between buffering it and replacing the snapshot.
	closed := observe(collector.FirstWindow + 5*time.Second)
	if len(closed) != 1 {
		t.Fatalf("closed = %+v, want the first window", closed)
	}
	first.put(closed[0])

	second, logs := testAgentAt(t, dir, client, start.Add(collector.FirstWindow+10*time.Second))
	ctx, cancel := context.WithCancel(context.Background())
	second.collect = func(_ context.Context, now time.Time) (collector.Observation, error) {
		cancel()
		return collector.Observation{Time: now}, nil
	}
	if err := second.run(ctx); err != nil {
		t.Fatal(err)
	}

	var closedWindow []v1.Report
	for _, r := range client.sent() {
		if r.WindowStart.Equal(start) {
			closedWindow = append(closedWindow, r)
		}
	}
	if len(closedWindow) != 1 || closedWindow[0].Nodes[0].ObservedSeconds != collector.FirstWindow.Seconds() {
		t.Fatalf("closed window sent as %+v, want it once and complete", closedWindow)
	}
	if logs.FilterMessage("discarding the window snapshot: its window is already buffered").Len() != 1 {
		t.Fatal("the discarded partial snapshot was not logged")
	}
}

func TestAgent_DiscardsAClosedWindowsSnapshotWhenTheBufferCannotBeRead(t *testing.T) {
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	a, logs := newTestAgent(t, &fakeSender{}, now)
	if err := os.RemoveAll(filepath.Join(filepath.Dir(a.snapshotPath), "buffer")); err != nil {
		t.Fatal(err)
	}
	a.restoreClosed(v1.Report{ClusterID: "test-cluster", WindowStart: now.Add(-time.Hour), WindowEnd: now, Nodes: []v1.Node{{Name: "node-a"}}})
	if logs.FilterMessage("discarding the window snapshot").Len() != 1 {
		t.Fatal("a snapshot that could not be checked against the buffer was not reported")
	}
	if logs.FilterMessage("buffering a closed window failed; it is lost").Len() != 0 {
		t.Fatal("a snapshot that could not be checked against the buffer must not be buffered")
	}
}

func TestAgent_ReportsASnapshotItCouldNotReplaceAfterAWindowCloses(t *testing.T) {
	start := recentHour()
	a, logs := newTestAgent(t, &fakeSender{outcome: reporter.Accepted}, start)
	at := start
	a.now = func() time.Time { return at }
	a.collect = func(_ context.Context, now time.Time) (collector.Observation, error) {
		return collector.Observation{Time: now, Nodes: []v1.Node{{Name: "node-a"}}}, nil
	}
	// A directory that is not empty can neither be replaced nor removed like a snapshot file.
	if err := os.MkdirAll(filepath.Join(a.snapshotPath, "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	for _, offset := range []time.Duration{0, 10 * time.Second, collector.FirstWindow + 5*time.Second} {
		at = start.Add(offset)
		a.poll(context.Background())
	}
	if logs.FilterMessage("saving the window snapshot failed; removing the closed window's").Len() != 1 {
		t.Fatal("a snapshot that could not be replaced was not logged")
	}
	if logs.FilterMessage("removing the closed window's snapshot failed; a restart may resend it partially").Len() != 1 {
		t.Fatal("a closed window's snapshot that could not be removed was not logged")
	}
}

// TestMain_ExitsNonZeroWithTheCause runs the test binary as the agent, because main exits the
// process.
func TestMain_ExitsNonZeroWithTheCause(t *testing.T) {
	if os.Getenv("AGENT_MAIN_UNDER_TEST") == "1" {
		os.Args = append(os.Args[:1], flag.Args()...)
		main()
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestMain_ExitsNonZeroWithTheCause$")
	cmd.Env = []string{"AGENT_MAIN_UNDER_TEST=1"}
	out, err := cmd.CombinedOutput()
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 1 {
		t.Fatalf("err = %v, want exit status 1; output:\n%s", err, out)
	}
	if !strings.Contains(string(out), "costnative-kubernetes-agent: configuration: COSTNATIVE_CLUSTER_TOKEN_FILE is required") {
		t.Fatalf("output = %q, want the configuration error on stderr", out)
	}
}

// An image pinned by digest names no version anywhere else, so whoever audits it asks the binary.
func TestMain_AnswersItsArguments(t *testing.T) {
	const version = "costnative-kubernetes-agent dev (commit unknown, built unknown)\n"
	for _, tc := range []struct {
		name   string
		args   []string
		code   int
		stdout string
		stderr string
	}{
		{"version", []string{"--version"}, 0, version, ""},
		{"help", []string{"--help"}, 0, "https://github.com/costnative/kubernetes-agent", ""},
		{"unknown", []string{"--endpoint=https://example.com"}, 1, "", `unknown argument "--endpoint=https://example.com"`},
		{"one too many", []string{"--version", "now"}, 1, "", `unknown argument "now"`},
		{"empty", []string{""}, 1, "", `unknown argument ""`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.Command(os.Args[0], append([]string{"-test.run=^TestMain_ExitsNonZeroWithTheCause$", "--"}, tc.args...)...)
			cmd.Env = []string{"AGENT_MAIN_UNDER_TEST=1"}
			var stdout, stderr strings.Builder
			cmd.Stdout, cmd.Stderr = &stdout, &stderr
			_ = cmd.Run()
			if got := cmd.ProcessState.ExitCode(); got != tc.code {
				t.Fatalf("exit status = %d, want %d; stderr:\n%s", got, tc.code, stderr.String())
			}
			if !strings.Contains(stdout.String(), tc.stdout) || !strings.Contains(stderr.String(), tc.stderr) {
				t.Fatalf("stdout = %q, stderr = %q; want %q and %q", stdout.String(), stderr.String(), tc.stdout, tc.stderr)
			}
			if tc.code != 0 && stdout.String() != "" {
				t.Fatalf("stdout = %q, want the error on stderr alone", stdout.String())
			}
		})
	}
}

// A token for another cluster on a volume that still buffers the earlier cluster's reports: the API
// refuses each of them as the wrong cluster, and that refusal stops all sending, so they are dropped
// at start and the new cluster's own reports stay to be sent.
func TestRun_DropsBufferedReportsOfTheClusterItNoLongerReports(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "cluster-id"), []byte("old-cluster\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	buffer, err := storage.Open(dir, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	hour := time.Now().UTC().Truncate(time.Hour)
	for i, cluster := range []string{"old-cluster", "test-cluster"} {
		start := hour.Add(time.Duration(i-3) * time.Hour)
		if err := buffer.Put(v1.Report{SchemaVersion: 1, ClusterID: cluster, WindowStart: start, WindowEnd: start.Add(time.Hour)}); err != nil {
			t.Fatal(err)
		}
	}

	if err := run(t.Context()); !errors.Is(err, rest.ErrNotInCluster) {
		t.Fatalf("err = %v, want rest.ErrNotInCluster wrapped", err)
	}
	entry, ok, err := buffer.Oldest()
	if err != nil || !ok || !entry.WindowStart.Equal(hour.Add(-2*time.Hour)) {
		t.Fatalf("oldest = %+v %v %v, want the token's cluster's report first", entry, ok, err)
	}
	if n, _ := buffer.Len(); n != 1 {
		t.Fatalf("buffered reports = %d, want only the token's cluster's", n)
	}
}

// A report of another cluster the start cannot drop would have the API refuse it and stop all
// sending, so the agent stops with the cause instead of starting beside it.
func TestRun_ReportsABufferedReportOfAnotherClusterItCannotDrop(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	buffer, err := storage.Open(dir, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	if err := buffer.Put(v1.Report{SchemaVersion: 1, ClusterID: "old-cluster", WindowStart: start, WindowEnd: start.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
	// The buffer turns read-only while the token is checked: after run's own write probe, before the drop.
	bufferDir := filepath.Join(dir, "buffer")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.URL.Path == "/v1/me" {
			if err := os.Chmod(bufferDir, 0o500); err != nil {
				t.Error(err)
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(agentToken))
			return
		}
		writeStored(w)
	}))
	t.Cleanup(srv.Close)
	t.Cleanup(func() { _ = os.Chmod(bufferDir, 0o700) })
	t.Setenv("COSTNATIVE_BASE_URL", srv.URL)

	if err := run(t.Context()); err == nil || !strings.Contains(err.Error(), "dropping buffered report") {
		t.Fatalf("err = %v, want the report it could not drop", err)
	}
	if n, _ := buffer.Len(); n != 1 {
		t.Fatalf("buffered reports = %d, want the report it could not drop kept", n)
	}
}

// A start that could not ask the API settles on the kept cluster, which can be stale after a failed
// save. Its buffered reports are kept for the API to judge, since dropping them on that guess loses the
// cluster's own reports for good.
func TestRun_KeepsTheBufferWhenItCannotCheckTheTokensCluster(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	t.Setenv("COSTNATIVE_BASE_URL", unreachableAPI(t))
	if err := os.WriteFile(filepath.Join(dir, "cluster-id"), []byte("old-cluster\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	buffer, err := storage.Open(dir, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC().Truncate(time.Hour).Add(-2 * time.Hour)
	if err := buffer.Put(v1.Report{SchemaVersion: 1, ClusterID: "test-cluster", WindowStart: start, WindowEnd: start.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}

	if err := run(t.Context()); !errors.Is(err, rest.ErrNotInCluster) {
		t.Fatalf("err = %v, want rest.ErrNotInCluster wrapped", err)
	}
	if n, _ := buffer.Len(); n != 1 {
		t.Fatalf("buffered reports = %d, want the report kept while the cluster is unverified", n)
	}
}

// askAgainAtOnce makes the agent ask for its cluster again without waiting.
func askAgainAtOnce(t *testing.T) {
	t.Helper()
	original := nextWait
	t.Cleanup(func() { nextWait = original })
	nextWait = func(backoff, _ time.Duration) (time.Duration, time.Duration) { return backoff, 0 }
}

// An agent started while the API is unreachable, with no cluster kept from an earlier start, learns its
// cluster once the API answers, keeps it, and reports.
func TestRun_LearnsItsClusterOnceTheAPIAnswers(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	askAgainAtOnce(t)
	var asked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/me" {
			writeStored(w)
			return
		}
		if asked.Add(1) < 3 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte(agentToken))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("COSTNATIVE_BASE_URL", srv.URL)
	healthPort(t)
	stubCluster(t, fakeKubernetes(t, true))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()

	for deadline := time.Now().Add(10 * time.Second); persistedClusterID(t, dir) != "test-cluster"; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("the agent kept no cluster after %d answers", asked.Load())
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("run = %v, want nil after its context ends", err)
	}
}

// A token the API refuses after an outage stops the agent as one refused at start does.
func TestRun_StopsWhenTheAPIRefusesTheTokenAfterAnOutage(t *testing.T) {
	validEnv(t, t.TempDir())
	askAgainAtOnce(t)
	var asked atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if asked.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"title":"Authentication Error","code":"UNAUTHORIZED","retryable":false}`))
	}))
	t.Cleanup(srv.Close)
	t.Setenv("COSTNATIVE_BASE_URL", srv.URL)
	healthPort(t)
	stubCluster(t, fakeKubernetes(t, true))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	if err := run(ctx); err == nil || !strings.Contains(err.Error(), "refused the token") {
		t.Fatalf("run = %v, want the refusal", err)
	}
}

// awaitingAgent is an agent that does not know its cluster until answer delivers it, polling a node
// every ten seconds of its clock.
func awaitingAgent(t *testing.T, dir string, client *fakeSender, start time.Time, answer <-chan clusterAnswer) (a *agent, polls *atomic.Int64) {
	t.Helper()
	a, _ = testAgentAt(t, dir, client, start)
	a.aggregator = collector.NewAggregator("", "test", "instance", 10*time.Second, start)
	polls = new(atomic.Int64)
	a.now = func() time.Time { return start.Add(time.Duration(polls.Load()) * 10 * time.Second) }
	a.collect = func(context.Context, time.Time) (collector.Observation, error) {
		at := start.Add(time.Duration(polls.Add(1)) * 10 * time.Second)
		return collector.Observation{Time: at, Nodes: []v1.Node{{Name: "node-a"}}}, nil
	}
	a.awaitCluster = func(ctx context.Context) clusterAnswer {
		select {
		case got := <-answer:
			return got
		case <-ctx.Done():
			return clusterAnswer{}
		}
	}
	a.named = func(id string) error { return reportFor(a.buffer, id, zap.NewNop()) }
	return a, polls
}

func awaitPolls(t *testing.T, polls *atomic.Int64, n int64) {
	t.Helper()
	for deadline := time.Now().Add(10 * time.Second); polls.Load() < n; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("polls = %d, want %d", polls.Load(), n)
		}
	}
}

// The usage collected before the API names the cluster is held, not sent and not lost: once it does,
// the reports cover the time since the start without a gap, each naming the cluster.
func TestAgent_HoldsItsUsageUntilTheAPINamesTheCluster(t *testing.T) {
	start := recentHour().Add(time.Minute)
	client := &fakeSender{outcome: reporter.Accepted}
	answer := make(chan clusterAnswer, 1)
	a, polls := awaitingAgent(t, t.TempDir(), client, start, answer)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.run(ctx) }()

	// The first window closes two minutes in.
	awaitPolls(t, polls, 20)
	if sent := client.sent(); len(sent) != 0 {
		t.Fatalf("sent = %+v before the cluster was known", sent)
	}
	answer <- clusterAnswer{clusterID: "test-cluster"}
	for deadline := time.Now().Add(10 * time.Second); len(client.sent()) == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("nothing was sent once the cluster was known")
		}
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	sent := client.sent()
	if !sent[0].WindowStart.Equal(start) || !sent[0].WindowEnd.Equal(start.Add(collector.FirstWindow)) || len(sent[0].Nodes) != 1 {
		t.Fatalf("first report = %+v, want the full window since the start", sent[0])
	}
	for i, r := range sent {
		if r.ClusterID != "test-cluster" {
			t.Errorf("report %d names cluster %q", i, r.ClusterID)
		}
		if i > 0 && !r.WindowStart.Equal(sent[i-1].WindowEnd) {
			t.Errorf("report %d starts at %s, want %s where the one before it ends", i, r.WindowStart, sent[i-1].WindowEnd)
		}
	}
}

// Stopped before the API answered, the agent sends nothing and keeps the usage, which the next start
// names and sends.
func TestAgent_StoppedWithoutItsClusterLeavesTheUsageForTheNextStart(t *testing.T) {
	start := recentHour().Add(time.Minute)
	dir := t.TempDir()
	client := &fakeSender{outcome: reporter.Accepted}
	a, polls := awaitingAgent(t, dir, client, start, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- a.run(ctx) }()
	awaitPolls(t, polls, 5)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if sent := client.sent(); len(sent) != 0 {
		t.Fatalf("sent = %+v without a cluster", sent)
	}

	next, _ := testAgentAt(t, dir, client, a.now())
	if err := reportFor(next.buffer, "test-cluster", zap.NewNop()); err != nil {
		t.Fatal(err)
	}
	next.shutdown()
	sent := client.sent()
	if len(sent) != 1 || sent[0].ClusterID != "test-cluster" || !sent[0].WindowStart.Equal(start) {
		t.Fatalf("sent = %+v, want the held window under the cluster's name", sent)
	}
}

// A refusal that arrives while the agent waits ends it with the reason and keeps the usage.
func TestAgent_RefusedWhileWaitingKeepsTheUsage(t *testing.T) {
	client := &fakeSender{outcome: reporter.Accepted}
	answer := make(chan clusterAnswer, 1)
	a, polls := awaitingAgent(t, t.TempDir(), client, recentHour().Add(time.Minute), answer)
	done := make(chan error, 1)
	go func() { done <- a.run(t.Context()) }()
	awaitPolls(t, polls, 5)
	refusal := errors.New("the Costnative API refused the token")
	answer <- clusterAnswer{err: refusal}

	if err := <-done; !errors.Is(err, refusal) {
		t.Fatalf("run = %v, want the refusal", err)
	}
	if n, _ := a.buffer.Len(); n == 0 || len(client.sent()) != 0 {
		t.Fatalf("buffered = %d, sent = %d; want the usage kept and none sent", n, len(client.sent()))
	}
}

// clusterAPI answers as the Costnative API does for cluster tokens. Each token names one cluster for
// good. A deleted cluster's token is refused with 401 by GET /v1/me and with 410 by the report
// endpoint, and a report naming another cluster than its token's with 403.
type clusterAPI struct {
	url string

	mu       sync.Mutex
	clusters map[string]string
	deleted  map[string]bool
	down     bool
	// meDown answers GET /v1/me alone with 503.
	meDown   bool
	asked    int
	accepted []v1.Report
	refused  []int
}

func newClusterAPI(t *testing.T, clusters map[string]string) *clusterAPI {
	t.Helper()
	api := &clusterAPI{clusters: clusters, deleted: map[string]bool{}}
	srv := httptest.NewServer(api)
	t.Cleanup(srv.Close)
	api.url = srv.URL
	return api
}

func (api *clusterAPI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	api.mu.Lock()
	defer api.mu.Unlock()
	me := r.URL.Path == "/v1/me"
	if me {
		api.asked++
	}
	refuse := func(status int, code string) {
		if !me {
			api.refused = append(api.refused, status)
		}
		w.WriteHeader(status)
		_, _ = fmt.Fprintf(w, `{"title":%q,"code":%q,"retryable":%t}`, code, code, status >= 500)
	}
	cluster, known := api.clusters[strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")]
	switch {
	case api.down, me && api.meDown:
		refuse(http.StatusServiceUnavailable, "unavailable")
		return
	case !known, me && api.deleted[cluster]:
		refuse(http.StatusUnauthorized, "unauthorized")
		return
	case me:
		_, _ = fmt.Fprintf(w, `{"tokenType":"cluster","tokenName":%q,"clusterId":%q}`, cluster, cluster)
		return
	case api.deleted[cluster]:
		refuse(http.StatusGone, "gone")
		return
	}
	var report v1.Report
	zr, err := gzip.NewReader(r.Body)
	if err == nil {
		err = json.NewDecoder(zr).Decode(&report)
	}
	switch {
	case err != nil:
		refuse(http.StatusBadRequest, "validation_error")
	case report.ClusterID != cluster:
		refuse(http.StatusForbidden, "forbidden")
	default:
		// The API stores a repeated window once. The agent repeats one when a stop cuts off the answer
		// to it, because the shutdown flush sends every report still in the buffer.
		if !slices.ContainsFunc(api.accepted, func(r v1.Report) bool {
			return r.ClusterID == report.ClusterID && r.WindowStart.Equal(report.WindowStart) && r.WindowEnd.Equal(report.WindowEnd)
		}) {
			api.accepted = append(api.accepted, report)
		}
		writeStored(w)
	}
}

func (api *clusterAPI) change(f func()) {
	api.mu.Lock()
	defer api.mu.Unlock()
	f()
}

func (api *clusterAPI) reports() []v1.Report {
	api.mu.Lock()
	defer api.mu.Unlock()
	return slices.Clone(api.accepted)
}

func (api *clusterAPI) refusals(status int) int {
	api.mu.Lock()
	defer api.mu.Unlock()
	n := 0
	for _, s := range api.refused {
		if s == status {
			n++
		}
	}
	return n
}

func (api *clusterAPI) questions() int {
	api.mu.Lock()
	defer api.mu.Unlock()
	return api.asked
}

func eventually(t *testing.T, within time.Duration, what string, done func() bool) {
	t.Helper()
	for deadline := time.Now().Add(within); !done(); time.Sleep(5 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatalf("not within %s: %s", within, what)
		}
	}
}

func writeToken(t *testing.T, path, token string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(token+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
}

// putHour buffers a report of cluster for the clock hour hours before this one.
func putHour(t *testing.T, buffer *storage.Buffer, cluster string, hours int) {
	t.Helper()
	start := time.Now().UTC().Truncate(time.Hour).Add(-time.Duration(hours) * time.Hour)
	if err := buffer.Put(v1.Report{SchemaVersion: 1, ClusterID: cluster, WindowStart: start, WindowEnd: start.Add(time.Hour)}); err != nil {
		t.Fatal(err)
	}
}

// startRun runs the agent against api at the shortest polling interval and returns what stops it.
func startRun(t *testing.T, dir string, api *clusterAPI) (stop func()) {
	t.Helper()
	t.Setenv("COSTNATIVE_BASE_URL", api.url)
	t.Setenv("COSTNATIVE_POLLING_INTERVAL", "5s")
	healthPort(t)
	stubCluster(t, fakeKubernetes(t, true))
	askAgainAtOnce(t)
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- run(ctx) }()
	return func() {
		t.Helper()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("run = %v, want nil after its context ends", err)
		}
	}
}

// A cluster deleted and added again under another name gives a token for another cluster, which the
// running agent moves to, and keeps for its next start, without a restart.
func TestRun_MovesToTheClusterOfATokenInstalledWhileItRuns(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	path := tokenFile(t, "old-token")
	t.Setenv("COSTNATIVE_CLUSTER_TOKEN_FILE", path)
	// Kept by an earlier start, so moving back to it below has to write it again.
	if err := os.WriteFile(filepath.Join(dir, "cluster-id"), []byte("old-cluster\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	api := newClusterAPI(t, map[string]string{"old-token": "old-cluster", "new-token": "new-cluster"})
	stop := startRun(t, dir, api)
	eventually(t, 10*time.Second, "the start asks about the first token", func() bool { return api.questions() > 0 })

	api.change(func() { api.deleted["old-cluster"] = true })
	writeToken(t, path, "new-token")
	eventually(t, 20*time.Second, "the new token's cluster is kept", func() bool { return persistedClusterID(t, dir) == "new-cluster" })

	// Back again: what the next offline start reads is the cluster of the token now, not of the last move.
	api.change(func() { api.deleted["old-cluster"] = false })
	writeToken(t, path, "old-token")
	eventually(t, 20*time.Second, "the first cluster is kept again", func() bool { return persistedClusterID(t, dir) == "old-cluster" })
	stop()
}

// A start that could not ask the API runs on the cluster it kept. Once the API answers, the agent
// learns whether the token still names that one, drops the reports it no longer may send, and sends
// the ones they held up.
func TestRun_AsksForItsClusterAgainAfterAnOfflineStart(t *testing.T) {
	dir := t.TempDir()
	validEnv(t, dir)
	t.Setenv("COSTNATIVE_CLUSTER_TOKEN_FILE", tokenFile(t, "new-token"))
	if err := os.WriteFile(filepath.Join(dir, "cluster-id"), []byte("old-cluster\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	buffer, err := storage.Open(dir, zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	putHour(t, buffer, "old-cluster", 3)
	putHour(t, buffer, "new-cluster", 2)
	api := newClusterAPI(t, map[string]string{"new-token": "new-cluster"})
	api.down = true
	stop := startRun(t, dir, api)
	eventually(t, 10*time.Second, "the agent asked while the API is down", func() bool { return api.questions() > 0 })
	if n, _ := buffer.Len(); n != 2 {
		t.Fatalf("buffered = %d, want both reports kept while the cluster is unverified", n)
	}

	api.change(func() { api.down = false })
	eventually(t, 20*time.Second, "the token's cluster is kept", func() bool { return persistedClusterID(t, dir) == "new-cluster" })
	// A stop between the API taking a report and the agent reading its answer sends the report once more.
	eventually(t, 20*time.Second, "the held report is sent", func() bool { n, err := buffer.Len(); return err == nil && n == 0 })
	stop()
	if sent := api.reports(); len(sent) != 1 || sent[0].ClusterID != "new-cluster" {
		t.Fatalf("accepted = %+v, want the new cluster's one buffered report", sent)
	}
	if n, _ := buffer.Len(); n != 0 {
		t.Fatalf("buffered = %d, want the old cluster's report dropped", n)
	}
}

// watchingAgent is an agent on token, polling a node every ten seconds of its clock, that reports to
// api for cluster. confirmed is whether the API named the cluster at its start.
func watchingAgent(t *testing.T, api *clusterAPI, path, cluster string, confirmed bool) (a *agent, polls *atomic.Int64, logs *observer.ObservedLogs) {
	t.Helper()
	start := recentHour().Add(time.Minute)
	a, logs = testAgentAt(t, t.TempDir(), nil, start)
	a.interval = 2 * time.Millisecond
	a.aggregator = collector.NewAggregator(cluster, "test", "instance", 10*time.Second, start)
	polls = new(atomic.Int64)
	a.now = func() time.Time { return start.Add(time.Duration(polls.Load()) * 10 * time.Second) }
	a.collect = func(context.Context, time.Time) (collector.Observation, error) {
		at := start.Add(time.Duration(polls.Add(1)) * 10 * time.Second)
		return collector.Observation{Time: at, Nodes: []v1.Node{{Name: "node-a"}}}, nil
	}
	read := (&config.Config{TokenFile: path}).ReadToken
	endpoint, err := url.Parse(api.url)
	if err != nil {
		t.Fatal(err)
	}
	client := reporter.NewClient(endpoint, read, "test", nil, nil)
	a.sender = reporter.NewSender(a.buffer, client, a.logger)
	first := clusterAnswer{result: reporter.Result{Outcome: reporter.Retry}}
	if first.token, err = read(); err != nil {
		t.Fatal(err)
	}
	if confirmed {
		first.clusterID = cluster
	}
	a.tokens = newTokenWatch(read, func(ctx context.Context) clusterAnswer { return tokenCluster(ctx, client, read) }, first, start)
	a.named = func(id string) error {
		if err := reportFor(a.buffer, id, zap.NewNop()); err != nil {
			return err
		}
		_, err := a.buffer.DropOtherClusters(id)
		return err
	}
	return a, polls, logs
}

// runAgent runs a until the returned function stops it.
func runAgent(t *testing.T, a *agent) (stop func()) {
	t.Helper()
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	done := make(chan error, 1)
	go func() { done <- a.run(ctx) }()
	return func() {
		t.Helper()
		cancel()
		if err := <-done; err != nil {
			t.Fatalf("run = %v, want nil after its context ends", err)
		}
	}
}

func acceptedFor(api *clusterAPI, cluster string) []v1.Report {
	return slices.DeleteFunc(api.reports(), func(r v1.Report) bool { return r.ClusterID != cluster })
}

// onlyFrom fails unless every report of cluster starts at since or later: earlier usage was collected
// for another cluster.
func onlyFrom(t *testing.T, api *clusterAPI, cluster string, since time.Time) {
	t.Helper()
	for _, r := range acceptedFor(api, cluster) {
		if r.WindowStart.Before(since) {
			t.Errorf("%s was sent usage from %s, before its token was installed at %s", cluster, r.WindowStart, since)
		}
	}
}

// The cluster is deleted, its reports are answered 410, and it is added again under another name: the
// installed token moves the agent, and the usage collected before stays out of the new cluster.
func TestAgent_ReportsForTheNewClusterAfterTheOldOneWasDeleted(t *testing.T) {
	api := newClusterAPI(t, map[string]string{"old-token": "old-cluster", "new-token": "new-cluster"})
	path := tokenFile(t, "old-token")
	a, polls, _ := watchingAgent(t, api, path, "old-cluster", true)
	stop := runAgent(t, a)
	eventually(t, 20*time.Second, "the old cluster reports", func() bool { return len(acceptedFor(api, "old-cluster")) > 0 })
	if n := api.questions(); n != 0 {
		t.Fatalf("GET /v1/me asked %d times about a token already answered for", n)
	}

	api.change(func() { api.deleted["old-cluster"] = true })
	eventually(t, 20*time.Second, "a report is refused with 410", func() bool { return api.refusals(http.StatusGone) > 0 })
	installed := a.now()
	writeToken(t, path, "new-token")
	eventually(t, 20*time.Second, "the new cluster reports", func() bool { return len(acceptedFor(api, "new-cluster")) > 0 })
	settled := polls.Load()
	awaitPolls(t, polls, settled+50)
	stop()
	onlyFrom(t, api, "new-cluster", installed)
	if n := api.questions(); n != 1 {
		t.Errorf("GET /v1/me asked %d times about one new token, want once", n)
	}
	if n, _ := a.buffer.Len(); n != 0 {
		t.Errorf("buffered = %d after the stop, want nothing left behind", n)
	}
}

// An agent on a kept cluster its token does not name has its reports refused with 403. Once the API
// names the token's cluster, the refused reports are gone, and the backoff they caused with them.
func TestAgent_ReportsForTheTokensClusterAfterAMismatch(t *testing.T) {
	api := newClusterAPI(t, map[string]string{"new-token": "new-cluster"})
	api.meDown = true
	a, _, _ := watchingAgent(t, api, tokenFile(t, "new-token"), "old-cluster", false)
	putHour(t, a.buffer, "old-cluster", 9)
	stop := runAgent(t, a)
	eventually(t, 20*time.Second, "a report is refused with 403", func() bool { return api.refusals(http.StatusForbidden) > 0 })
	eventually(t, 20*time.Second, "the agent asks again and again", func() bool { return api.questions() > 1 })
	if n, _ := a.buffer.Len(); n == 0 {
		t.Fatal("the refused report was dropped before the API named the token's cluster")
	}

	answered := a.now()
	api.change(func() { api.meDown = false })
	// Under the 30 seconds and more of the refused report's backoff, which the first one draws from.
	eventually(t, 20*time.Second, "the new cluster reports", func() bool { return len(acceptedFor(api, "new-cluster")) > 0 })
	stop()
	onlyFrom(t, api, "new-cluster", answered)
	if n := len(acceptedFor(api, "old-cluster")); n != 0 {
		t.Errorf("%d reports accepted for a cluster no token names", n)
	}
}

// A rotated token names the same cluster, so nothing collected or buffered is lost, whatever the
// refused token held up, and the buffer goes out without waiting for the refusal's backoff.
func TestAgent_KeepsItsUsageWhenTheTokenIsRotated(t *testing.T) {
	for _, tc := range []struct {
		name string
		// between is a token the file holds before the one that works.
		between string
		last    string
	}{
		{"to a new token", "", "rotated-token"},
		{"through a token the API refuses", "mistyped-token", "rotated-token"},
		{"back to the token it had", "mistyped-token", "old-token"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api := newClusterAPI(t, map[string]string{})
			path := tokenFile(t, "old-token")
			a, polls, logs := watchingAgent(t, api, path, "prod", true)
			start, _ := a.aggregator.Window()
			stop := runAgent(t, a)
			eventually(t, 20*time.Second, "a report is refused with 401", func() bool { return api.refusals(http.StatusUnauthorized) > 0 })
			if tc.between != "" {
				writeToken(t, path, tc.between)
				eventually(t, 20*time.Second, "the refused token is logged", func() bool {
					return logs.FilterMessage("the API token cannot report a cluster; usage is still collected and kept").Len() > 0
				})
				awaitPolls(t, polls, polls.Load()+20)
			}

			api.change(func() { api.clusters[tc.last] = "prod" })
			writeToken(t, path, tc.last)
			eventually(t, 20*time.Second, "the held reports are sent", func() bool { return len(api.reports()) > 0 })
			stop()
			sent := api.reports()
			if !sent[0].WindowStart.Equal(start) {
				t.Errorf("first report starts at %s, want %s where the agent started", sent[0].WindowStart, start)
			}
			for i := 1; i < len(sent); i++ {
				if !sent[i].WindowStart.Equal(sent[i-1].WindowEnd) {
					t.Errorf("report %d starts at %s, want %s where the one before it ends", i, sent[i].WindowStart, sent[i-1].WindowEnd)
				}
			}
		})
	}
}

// A refused token is asked about with a growing backoff, not at every poll.
func TestAgent_AsksAboutARefusedTokenWithBackoff(t *testing.T) {
	api := newClusterAPI(t, map[string]string{"old-token": "prod"})
	path := tokenFile(t, "old-token")
	a, polls, _ := watchingAgent(t, api, path, "prod", true)
	original := nextWait
	t.Cleanup(func() { nextWait = original })
	nextWait = func(backoff, _ time.Duration) (time.Duration, time.Duration) {
		next := max(2*backoff, 30*time.Second)
		return next, next
	}
	stop := runAgent(t, a)
	writeToken(t, path, "mistyped-token")
	eventually(t, 20*time.Second, "the new token is asked about", func() bool { return api.questions() > 0 })
	// An hour of the agent's clock: 30s, 1m, 2m, 4m, 8m, 16m and 32m apart is seven more at most.
	awaitPolls(t, polls, polls.Load()+360)
	stop()
	if n := api.questions(); n < 2 || n > 9 {
		t.Fatalf("asked %d times in an hour, want a backoff that doubles", n)
	}
}

// An answer about a token that was replaced while the API was asked changes nothing: dropping the
// buffer on it could not be undone.
func TestAgent_IgnoresTheAnswerAboutATokenAlreadyReplaced(t *testing.T) {
	api := newClusterAPI(t, map[string]string{"old-token": "prod"})
	path := tokenFile(t, "old-token")
	a, _, _ := watchingAgent(t, api, path, "prod", true)
	putHour(t, a.buffer, "prod", 2)
	start, _ := a.aggregator.Window()

	if err := a.learned(clusterAnswer{token: "mistaken-token", clusterID: "other"}); err != nil {
		t.Fatal(err)
	}
	if n, _ := a.buffer.Len(); n != 1 {
		t.Fatalf("buffered = %d, want the report kept", n)
	}
	if again, _ := a.aggregator.Window(); !again.Equal(start) || a.tokens.confirmed != "old-token" {
		t.Fatalf("window start = %s, confirmed = %q; want both unchanged", again, a.tokens.confirmed)
	}
}

// A mounted Secret can be missing for a moment while it is replaced. Nothing is asked then.
func TestAgent_AsksNothingWhileTheTokenFileCannotBeRead(t *testing.T) {
	api := newClusterAPI(t, map[string]string{"old-token": "prod"})
	path := tokenFile(t, "old-token")
	a, _, _ := watchingAgent(t, api, path, "prod", true)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	a.checkToken(t.Context())
	if a.tokens.asking || a.tokens.confirmed != "old-token" {
		t.Fatalf("asking = %t, confirmed = %q; want the agent to wait for the file", a.tokens.asking, a.tokens.confirmed)
	}
}

// Reports of the previous cluster that cannot be dropped would be refused and hold up the new
// cluster's, so the agent stops with the cause, as a start does.
func TestAgent_StopsWhenItCannotDropThePreviousClustersReports(t *testing.T) {
	api := newClusterAPI(t, map[string]string{"old-token": "old-cluster", "new-token": "new-cluster"})
	path := tokenFile(t, "old-token")
	a, _, _ := watchingAgent(t, api, path, "old-cluster", true)
	broken := errors.New("dropping buffered report: read-only file system")
	a.named = func(string) error { return broken }
	done := make(chan error, 1)
	go func() { done <- a.run(t.Context()) }()
	writeToken(t, path, "new-token")
	select {
	case err := <-done:
		if !errors.Is(err, broken) {
			t.Fatalf("run = %v, want the drop's failure", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the agent kept running beside reports it could not drop")
	}
}
