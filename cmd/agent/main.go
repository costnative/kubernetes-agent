// Command agent collects Kubernetes usage and reports it to Costnative.
package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	authenticationv1 "k8s.io/api/authentication/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"

	v1 "github.com/costnative/kubernetes-agent/api/v1"
	"github.com/costnative/kubernetes-agent/internal/collector"
	"github.com/costnative/kubernetes-agent/internal/config"
	"github.com/costnative/kubernetes-agent/internal/metrics"
	"github.com/costnative/kubernetes-agent/internal/reporter"
	"github.com/costnative/kubernetes-agent/internal/storage"
)

var (
	Version   = "dev"
	BuildTime = "unknown"
	GitCommit = "unknown"
)

// inClusterConfig reads the pod's service account from fixed paths no test can provide, so a test
// replaces it to reach the startup that follows.
var inClusterConfig = rest.InClusterConfig

// listen binds the health and metrics port. A test replaces it to hand run a listener the test bound
// itself, because a port found free and released can be taken by another listener before run binds it.
var listen = net.Listen

// nextWait is how long to wait before asking the API again for the token's cluster. A test replaces it
// to ask again at once.
var nextWait = reporter.NextWait

const (
	snapshotEvery   = 5 * time.Minute
	shutdownTimeout = 20 * time.Second

	healthStaleIntervals = 5
	healthStaleFloor     = 10 * time.Minute
	snapshotFile         = "window.json"
)

const help = "costnative-kubernetes-agent reports a Kubernetes cluster's usage to Costnative. Its Helm chart installs and configures it: https://github.com/costnative/kubernetes-agent"

func main() {
	if len(os.Args) > 1 {
		text, err := answer(os.Args[1:])
		if err != nil {
			fail(err)
		}
		fmt.Println(text)
		return
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		fail(err)
	}
}

func fail(err error) {
	fmt.Fprintf(os.Stderr, "costnative-kubernetes-agent: %v\n", err)
	os.Exit(1)
}

// answer is what the agent prints for its command line. It takes its configuration from environment
// variables alone, so an argument it does not know is an error rather than a setting that is ignored.
func answer(args []string) (string, error) {
	text := ""
	switch args[0] {
	case "--version":
		text = fmt.Sprintf("costnative-kubernetes-agent %s (commit %s, built %s)", Version, GitCommit, BuildTime)
	case "--help":
		text = help
	default:
		return "", unknownArgument(args[0])
	}
	if len(args) > 1 {
		return "", unknownArgument(args[1])
	}
	return text, nil
}

func unknownArgument(arg string) error {
	return fmt.Errorf("unknown argument %q: the agent takes --version or --help, and its settings from environment variables", arg)
}

// run starts the agent and returns when ctx ends or the agent cannot continue.
func run(ctx context.Context) error {
	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("configuration: %w", err)
	}
	logger, err := newLogger(cfg.LogLevel, cfg.LogFormat)
	if err != nil {
		return err
	}
	defer func() { _ = logger.Sync() }()
	if limit := applyMemoryLimit(cfg, os.LookupEnv, debug.SetMemoryLimit); limit > 0 {
		logger.Info("keeping memory under a soft limit", zap.Int64("go_memory_limit_bytes", limit), zap.Int64("container_memory_limit_bytes", cfg.MemoryLimitBytes))
	}
	logger.Info("starting costnative-kubernetes-agent",
		zap.String("version", Version), zap.String("git_commit", GitCommit), zap.String("build_time", BuildTime),
		zap.String("base_url", cfg.BaseURL.String()),
		zap.Duration("polling_interval", cfg.PollingInterval))

	buffer, err := storage.Open(cfg.DataDir, logger)
	if err != nil {
		return err
	}
	instanceID, err := storage.InstanceID(cfg.DataDir)
	if err != nil {
		return err
	}
	kept, err := storage.ClusterID(cfg.DataDir)
	if err != nil {
		return err
	}
	reports := reporter.NewClient(cfg.BaseURL, cfg.ReadToken, Version, cfg.ProxyURL, cfg.RootCAs)
	ask := func(ctx context.Context) clusterAnswer { return tokenCluster(ctx, reports, cfg.ReadToken) }
	first := ask(ctx)
	if first.err != nil {
		return first.err
	}
	clusterID := first.clusterID
	// named settles the cluster the API names for the token: only that one is sure enough to drop the
	// reports of others on, since a kept one can be stale and a drop cannot be undone.
	named := func(id string) error {
		if id != kept {
			if err := storage.SaveClusterID(cfg.DataDir, id); err != nil {
				logger.Warn("keeping the token's cluster failed; a restart while the API is unreachable holds its reports until the API answers", zap.Error(err))
			} else {
				kept = id
			}
		}
		if err := reportFor(buffer, id, logger); err != nil {
			return err
		}
		_, err := buffer.DropOtherClusters(id)
		return err
	}
	var awaitCluster func(context.Context) clusterAnswer
	switch {
	case clusterID != "":
		if err := named(clusterID); err != nil {
			return err
		}
	case kept != "":
		logger.Warn("could not check the API token at start; reports are sent and retried as usual",
			zap.Int("status", first.result.Status), zap.String("message", first.result.Message))
		clusterID = kept
		if err := reportFor(buffer, clusterID, logger); err != nil {
			return err
		}
	default:
		logger.Warn("could not read the cluster from the API token at start; usage is collected and held until the API answers",
			zap.Int("status", first.result.Status), zap.String("message", first.result.Message))
		awaitCluster = func(ctx context.Context) clusterAnswer {
			return askUntilAnswered(ctx, ask, first.result, logger)
		}
	}

	ctx, stop := context.WithCancel(ctx)
	defer stop()

	var ready atomic.Bool
	var lastSuccess atomic.Int64
	lastSuccess.Store(time.Now().UnixNano())
	server := &http.Server{
		Addr:              net.JoinHostPort("", strconv.Itoa(cfg.MetricsPort)),
		Handler:           newMux(&ready, func() error { return pollHealth(&lastSuccess, cfg.PollingInterval, time.Now()) }),
		ReadHeaderTimeout: 5 * time.Second,
	}
	serverErr := make(chan error, 1)
	// Read before the goroutine, which can outlive run: a test restores the seam once run returns.
	bind := listen
	go func() {
		l, err := bind("tcp", server.Addr)
		if err == nil {
			err = server.Serve(l)
		}
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			serverErr <- fmt.Errorf("serving health and metrics on %s: %w", server.Addr, err)
		}
	}()
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	restCfg, err := inClusterConfig()
	if err != nil {
		return fmt.Errorf("in-cluster configuration: %w", err)
	}
	client, err := collector.NewClient(restCfg, cfg)
	if err != nil {
		return fmt.Errorf("kubernetes client: %w", err)
	}
	token := newKubeletToken(client, cfg.Namespace, cfg.KubeletServiceAccount, time.Now)
	kubeletClient, err := kubeletHTTPClient(restCfg, cfg.KubeletInsecureSkipVerify, token)
	if err != nil {
		return err
	}

	metadata := collector.NewMetadata(client, cfg, logger)
	if err := metadata.Start(ctx); err != nil {
		return err
	}
	kubelet := collector.NewKubeletCollector(kubeletClient, cfg.KubeletAddressTypes, cfg.ScrapeConcurrency, logger)
	// Read beside the polls, never in one, so a slow /version never delays a report.
	serverVersion := collector.NewServerVersion(client, logger)
	go serverVersion.Run(ctx)

	a := &agent{
		interval:     cfg.PollingInterval,
		snapshotPath: filepath.Join(cfg.DataDir, snapshotFile),
		aggregator:   collector.NewAggregator(clusterID, Version, instanceID, cfg.PollingInterval, time.Now()),
		buffer:       buffer,
		sender:       reporter.NewSender(buffer, reports, logger),
		collect:      collectFunc(metadata, kubelet, serverVersion.Current),
		now:          time.Now,
		ready:        &ready,
		logger:       logger,
		lastSuccess:  &lastSuccess,
		awaitCluster: awaitCluster,
		tokens:       newTokenWatch(cfg.ReadToken, ask, first, time.Now()),
		named:        named,
	}

	done := make(chan error, 1)
	go func() { done <- a.run(ctx) }()
	select {
	case err := <-serverErr:
		stop()
		<-done
		return err
	case err := <-done:
		if err == nil {
			logger.Info("agent stopped")
		}
		return err
	}
}

// reportFor makes clusterID the cluster this agent's reports name, those it buffered before it knew
// its cluster included.
func reportFor(buffer *storage.Buffer, clusterID string, logger *zap.Logger) error {
	logger.Info("reporting for cluster", zap.String("cluster_id", clusterID))
	metrics.Info.Reset()
	metrics.Info.WithLabelValues(Version, clusterID).Set(1)
	return buffer.NameCluster(clusterID)
}

// clusterTokenType is the token type GET /v1/me names for a cluster token, the only kind the report
// endpoint accepts.
const clusterTokenType = "cluster"

// tokenCluster asks the API which cluster the agent's token names. The answer holds an error for a
// token every report would be refused with: the API refuses it, it is not a cluster token, or its
// cluster was deleted. At start the pod then exits with the reason in its log and restarts once it is
// fixed, and buffered reports stay on the volume. When the API cannot be reached, answers 429 or 5xx,
// or a proxy refuses in its place, the cluster is empty and the Result says what happened.
func tokenCluster(ctx context.Context, client *reporter.Client, read func() (string, error)) clusterAnswer {
	// Read before the client reads it again: a token replaced in between is then taken for one not
	// asked about yet, never for the one the answer names. A file it cannot read fails the client too.
	token, _ := read()
	me, res := client.Me(ctx)
	got := clusterAnswer{token: token, result: res}
	if res.Outcome == reporter.Unauthorized && res.FromAPI {
		got.err = fmt.Errorf("the Costnative API refused the token (HTTP %d: %s): %s", res.Status, res.Message, reporter.Advice(res))
		return got
	}
	if res.Outcome != reporter.Accepted {
		return got
	}
	const mint = "in Costnative, use Add cluster on the Kubernetes page, or New token on the cluster, and put that token in clusterToken (or in the Secret existingSecret names); buffered reports are kept and sent then"
	switch {
	case me.TokenType != clusterTokenType:
		got.err = fmt.Errorf("the API token %q is not a cluster token, and only a cluster token can report a cluster: %s", me.TokenName, mint)
	case me.ClusterID == "":
		got.err = fmt.Errorf("the cluster the API token %q belongs to was deleted in Costnative: "+
			"add the cluster again with Add cluster on the Kubernetes page, and install its new token, or uninstall the agent", me.TokenName)
	default:
		got.clusterID = me.ClusterID
	}
	return got
}

// askUntilAnswered asks for the token's cluster again after each wait until the API answers, first
// after last, an answer that did not name it. Its answer names no cluster and holds no error only when
// ctx ends first.
func askUntilAnswered(ctx context.Context, ask func(context.Context) clusterAnswer, last reporter.Result, logger *zap.Logger) clusterAnswer {
	var backoff, wait time.Duration
	for {
		backoff, wait = nextWait(backoff, last.RetryAfter)
		select {
		case <-ctx.Done():
			return clusterAnswer{}
		case <-time.After(wait):
		}
		got := ask(ctx)
		if got.clusterID != "" || got.err != nil {
			return got
		}
		if ctx.Err() == nil {
			logger.Warn("could not read the cluster from the API token; usage is held until the API answers",
				zap.Int("status", got.result.Status), zap.String("message", got.result.Message))
		}
		last = got.result
	}
}

// applyMemoryLimit sets the Go runtime's soft memory limit from the container's, unless GOMEMLIMIT
// already sets one, and returns what it set.
func applyMemoryLimit(cfg *config.Config, lookup func(string) (string, bool), set func(int64) int64) int64 {
	if v, ok := lookup("GOMEMLIMIT"); ok && v != "" {
		return 0
	}
	limit := cfg.GoMemoryLimit()
	if limit > 0 {
		set(limit)
	}
	return limit
}

func newMux(ready *atomic.Bool, healthy func() error) *http.ServeMux {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		if err := healthy(); err != nil {
			http.Error(w, err.Error(), http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !ready.Load() {
			http.Error(w, "waiting for the first poll", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ok\n"))
	})
	mux.Handle("/metrics", promhttp.Handler())
	return mux
}

// kubeletHTTPClient sends only the metrics account's token that token mints, never the agent's own,
// and verifies kubelets against the cluster CA unless skipVerify. Many distributions (kind, Talos)
// serve kubelet certificates that are self-signed per node, which only skipVerify accepts, and then
// whatever answers on a node's kubelet port receives the token.
func kubeletHTTPClient(restCfg *rest.Config, skipVerify bool, token *kubeletToken) (*http.Client, error) {
	cfg := rest.AnonymousClientConfig(restCfg)
	if skipVerify {
		cfg.TLSClientConfig = rest.TLSClientConfig{Insecure: true}
	}
	rt, err := rest.TransportFor(cfg)
	if err != nil {
		return nil, fmt.Errorf("kubelet transport: %w", err)
	}
	return &http.Client{Transport: kubeletAuth{token: token, next: rt}}, nil
}

const (
	// kubeletTokenSeconds is how long a minted kubelet token is valid.
	kubeletTokenSeconds = 3600
	// kubeletTokenRetry is how long a failed token request is answered from memory, so the scrapes
	// of one poll, which all fail together, make one request, while the next poll, at least five
	// seconds later, makes a new one.
	kubeletTokenRetry = 2 * time.Second
	// kubeletTokenTimeout bounds one token request. It runs on a context of its own, not a
	// scrape's, so a hung API server ends the request rather than every scrape waiting on it.
	kubeletTokenTimeout = 30 * time.Second
)

// kubeletToken mints, through the TokenRequest API, short-lived tokens for the service account
// whose only permission is reading node metrics, so a kubelet never sees the agent's own token,
// which reads every pod.
type kubeletToken struct {
	client    kubernetes.Interface
	namespace string
	account   string
	now       func() time.Time

	mu                 sync.Mutex
	token              string
	renewAt, expiresAt time.Time
	failure            error
	failedAt           time.Time
	// inFlight is closed when the one token request in flight ends; nil while none is.
	inFlight chan struct{}
}

func newKubeletToken(client kubernetes.Interface, namespace, account string, now func() time.Time) *kubeletToken {
	return &kubeletToken{client: client, namespace: namespace, account: account, now: now}
}

// get returns the token, starting a renewal once four fifths of its life has passed. While the
// token is still valid it never waits: the renewal runs in the background, one at a time, so
// kubelet scrapes do not depend on the API server answering. Without a valid token, get waits for
// the request in flight, at most until ctx ends, and returns its failure, a *collector.TokenError,
// which it repeats for kubeletTokenRetry before asking again.
func (k *kubeletToken) get(ctx context.Context) (string, error) {
	for {
		k.mu.Lock()
		now := k.now()
		token, failure := k.token, k.failure
		valid := token != "" && now.Before(k.expiresAt)
		if valid && now.Before(k.renewAt) {
			k.mu.Unlock()
			return token, nil
		}
		if k.inFlight == nil && (failure == nil || now.Sub(k.failedAt) >= kubeletTokenRetry) {
			k.inFlight = make(chan struct{})
			go k.renew(context.WithoutCancel(ctx), k.inFlight)
		}
		done := k.inFlight
		k.mu.Unlock()
		switch {
		case valid:
			return token, nil
		case done == nil:
			return "", failure
		}
		select {
		case <-done:
		case <-ctx.Done():
			return "", &collector.TokenError{Err: fmt.Errorf("service account %s: %w", k.account, ctx.Err())}
		}
	}
}

// renew makes one token request, bounded by kubeletTokenTimeout and not ended by the caller that
// started it, stores its outcome and closes done.
func (k *kubeletToken) renew(detached context.Context, done chan struct{}) {
	ctx, cancel := context.WithTimeout(detached, kubeletTokenTimeout)
	defer cancel()
	began := k.now()
	token, expires, err := k.request(ctx, began)
	k.mu.Lock()
	if err != nil {
		k.failure, k.failedAt = err, k.now()
	} else {
		k.token, k.expiresAt, k.failure = token, expires, nil
		k.renewAt = began.Add(expires.Sub(began) * 4 / 5)
	}
	k.inFlight = nil
	k.mu.Unlock()
	close(done)
}

func (k *kubeletToken) request(ctx context.Context, now time.Time) (string, time.Time, error) {
	seconds := int64(kubeletTokenSeconds)
	tr, err := k.client.CoreV1().ServiceAccounts(k.namespace).CreateToken(ctx, k.account, &authenticationv1.TokenRequest{
		Spec: authenticationv1.TokenRequestSpec{ExpirationSeconds: &seconds},
	}, metav1.CreateOptions{})
	switch {
	case err != nil:
	case tr.Status.Token == "":
		err = errors.New("the API server returned no token")
	case !tr.Status.ExpirationTimestamp.After(now):
		err = errors.New("the API server returned a token already expired")
	}
	if err != nil {
		return "", time.Time{}, &collector.TokenError{Err: fmt.Errorf("service account %s: %w", k.account, err)}
	}
	return tr.Status.Token, tr.Status.ExpirationTimestamp.Time, nil
}

// kubeletAuth adds the metrics account's token to each kubelet request.
type kubeletAuth struct {
	token *kubeletToken
	next  http.RoundTripper
}

func (a kubeletAuth) RoundTrip(r *http.Request) (*http.Response, error) {
	token, err := a.token.get(r.Context())
	if err != nil {
		return nil, err
	}
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+token)
	return a.next.RoundTrip(r)
}

// collectFunc polls once and stamps the API server's version as kubernetesVersion last read it.
func collectFunc(metadata *collector.Metadata, kubelet *collector.KubeletCollector, kubernetesVersion func() string) func(context.Context, time.Time) (collector.Observation, error) {
	return func(ctx context.Context, now time.Time) (collector.Observation, error) {
		obs, err := collector.Collect(ctx, metadata, kubelet, now)
		obs.KubernetesVersion = kubernetesVersion()
		return obs, err
	}
}

type agent struct {
	interval     time.Duration
	snapshotPath string
	aggregator   *collector.Aggregator
	buffer       *storage.Buffer
	sender       *reporter.Sender
	collect      func(context.Context, time.Time) (collector.Observation, error)
	now          func() time.Time
	ready        *atomic.Bool
	logger       *zap.Logger
	// lastSuccess is when the last poll succeeded, or the agent started, in Unix nanoseconds.
	lastSuccess *atomic.Int64
	// awaitCluster, set when the agent starts without knowing its cluster, returns it once the API
	// names it. Until then reports are buffered and none is sent. Nil when the cluster is known.
	awaitCluster func(context.Context) clusterAnswer
	// tokens notices a token whose cluster the API has not named yet. Nil when the token is not watched.
	tokens *tokenWatch
	// named settles the cluster the API named for the token.
	named func(clusterID string) error
}

// healthy fails once no poll has succeeded for longer than a live agent ever takes: five intervals,
// and at least ten minutes, which a first poll of a cluster at the caps fits in.
func (a *agent) healthy() error {
	return pollHealth(a.lastSuccess, a.interval, a.now())
}

func pollHealth(lastSuccess *atomic.Int64, interval time.Duration, now time.Time) error {
	last := time.Unix(0, lastSuccess.Load())
	if since := now.Sub(last); since > max(healthStaleIntervals*interval, healthStaleFloor) {
		return fmt.Errorf("no successful poll since %s, %s ago", last.UTC().Format(time.RFC3339), since.Round(time.Second))
	}
	return nil
}

// run polls until ctx ends, then closes the open window and flushes the buffer on a fresh
// context, because ctx is already cancelled by then. It ends with an error when the API answers that
// the token can report no cluster.
func (a *agent) run(ctx context.Context) error {
	if closed, err := a.aggregator.RestoreSnapshot(a.snapshotPath, a.now()); err != nil {
		a.logger.Warn("discarding the window snapshot", zap.Error(err))
	} else if closed != nil {
		a.restoreClosed(*closed)
	}
	start, end := a.aggregator.Window()
	a.logger.Info("collecting", zap.Time("window_start", start), zap.Time("window_end", end))

	senderCtx, stopSender := context.WithCancel(context.Background())
	var senderDone sync.WaitGroup
	startSender := func() {
		senderDone.Add(1)
		go func() {
			defer senderDone.Done()
			a.sender.Run(senderCtx)
		}()
		a.sender.Wake()
	}
	defer stopSender()

	clusterKnown := a.awaitCluster == nil
	answer := make(chan clusterAnswer, 1)
	if clusterKnown {
		startSender()
	} else {
		go func() { answer <- a.awaitCluster(ctx) }()
	}
	var answers <-chan clusterAnswer
	if a.tokens != nil {
		answers = a.tokens.answers
	}

	ticker := time.NewTicker(a.interval)
	defer ticker.Stop()
	lastSnapshot := a.now()
	a.poll(ctx)
	for {
		select {
		case <-ctx.Done():
			stopSender()
			senderDone.Wait()
			if clusterKnown {
				a.shutdown()
			} else {
				a.hold()
			}
			return nil
		case got := <-answer:
			if got.err == nil && got.clusterID == "" {
				// ctx ended before the API answered.
				continue
			}
			if err := a.settle(got); err != nil {
				a.hold()
				return err
			}
			clusterKnown = true
			startSender()
		case got := <-answers:
			if ctx.Err() != nil {
				// The question was cut short by the shutdown, or the next start asks it again.
				continue
			}
			if err := a.learned(got); err != nil {
				stopSender()
				senderDone.Wait()
				a.closeOpenWindow()
				return err
			}
		case <-ticker.C:
			if clusterKnown {
				a.checkToken(ctx)
			}
			a.poll(ctx)
			if now := a.now(); now.Sub(lastSnapshot) >= snapshotEvery {
				lastSnapshot = now
				if err := a.aggregator.SaveSnapshot(a.snapshotPath); err != nil {
					a.logger.Warn("saving the window snapshot failed", zap.Error(err))
				}
			}
		}
	}
}

func (a *agent) poll(ctx context.Context) {
	began, at := time.Now(), a.now()
	obs, err := a.collect(ctx, at)
	metrics.PollDuration.Observe(time.Since(began).Seconds())
	if err != nil {
		if ctx.Err() == nil {
			a.logger.Warn("poll failed", zap.Error(err))
		}
		return
	}
	a.ready.Store(true)
	a.lastSuccess.Store(at.UnixNano())
	closed := a.aggregator.Observe(obs)
	for _, r := range closed {
		a.put(r)
	}
	if len(closed) > 0 {
		a.replaceSnapshot()
	}
	// While the API is asked about a new token, a report would be refused if it names another cluster.
	// The answer wakes the sender.
	if a.tokens == nil || !a.tokens.asking {
		a.sender.Wake()
	}
}

// replaceSnapshot saves the window that is open now over the snapshot of one that just closed, so a
// restart before the next periodic save never restores the closed window's partial copy, which the
// API would store over the complete report.
func (a *agent) replaceSnapshot() {
	err := a.aggregator.SaveSnapshot(a.snapshotPath)
	if err == nil {
		return
	}
	a.logger.Warn("saving the window snapshot failed; removing the closed window's", zap.Error(err))
	if err := os.Remove(a.snapshotPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		a.logger.Error("removing the closed window's snapshot failed; a restart may resend it partially", zap.Error(err))
	}
}

// restoreClosed buffers a window that closed while the agent was down, unless the buffer already
// holds it: a crash between buffering a closing window and replacing its snapshot leaves the
// partial snapshot behind, which the API would store over the complete report.
func (a *agent) restoreClosed(r v1.Report) {
	held, err := a.buffer.Holds(r.WindowStart)
	switch {
	case err != nil:
		a.logger.Warn("discarding the window snapshot", zap.Error(err))
	case held:
		a.logger.Info("discarding the window snapshot: its window is already buffered", zap.Time("window_start", r.WindowStart))
	default:
		a.put(r)
	}
}

func (a *agent) put(r v1.Report) {
	if err := r.CheckSize(); err != nil {
		metrics.OverSupportedSize.Set(1)
		a.logger.Error("the cluster exceeds the size Costnative collects; this window is not sent",
			zap.Error(err), zap.Time("window_start", r.WindowStart), zap.Time("window_end", r.WindowEnd))
		return
	}
	metrics.OverSupportedSize.Set(0)
	if err := a.buffer.Put(r); err != nil {
		a.logger.Error("buffering a closed window failed; it is lost", zap.Error(err))
		return
	}
	a.logger.Info("window closed", zap.Time("window_start", r.WindowStart), zap.Time("window_end", r.WindowEnd),
		zap.Int("nodes", len(r.Nodes)), zap.Int("pods", len(r.Pods)), zap.Any("unscraped_nodes", r.UnscrapedNodes))
}

// settle makes the answered cluster the one this agent reports for.
func (a *agent) settle(got clusterAnswer) error {
	if got.err != nil {
		return got.err
	}
	if a.tokens != nil {
		a.tokens.last, a.tokens.confirmed = got.token, got.token
	}
	a.aggregator.NameCluster(got.clusterID)
	return a.named(got.clusterID)
}

func (a *agent) shutdown() {
	a.logger.Info("shutting down: closing the open window and flushing the buffer")
	a.closeOpenWindow()
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	a.sender.Drain(ctx, true)
	if n, err := a.buffer.Len(); err == nil && n > 0 {
		a.logger.Warn("reports left in the buffer are sent on the next start", zap.Int("buffered_reports", n))
	}
}

// hold ends an agent that does not know its cluster: its usage waits on the data directory for a start
// the API answers.
func (a *agent) hold() {
	a.logger.Warn("shutting down without knowing the cluster: usage is kept in the data directory and sent once the API names it")
	a.closeOpenWindow()
}

func (a *agent) closeOpenWindow() {
	if r, ok := a.aggregator.Finish(a.now()); ok {
		a.put(r)
	}
	if err := os.Remove(a.snapshotPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		a.logger.Warn("removing the window snapshot failed", zap.Error(err))
	}
}

func newLogger(level, format string) (*zap.Logger, error) {
	var lvl zapcore.Level
	if err := lvl.UnmarshalText([]byte(level)); err != nil {
		return nil, fmt.Errorf("log level %q: %w", level, err)
	}
	cfg := zap.NewProductionConfig()
	if format == "console" {
		cfg = zap.NewDevelopmentConfig()
	}
	cfg.Level = zap.NewAtomicLevelAt(lvl)
	cfg.EncoderConfig.EncodeTime = zapcore.ISO8601TimeEncoder
	logger, err := cfg.Build()
	if err != nil {
		return nil, fmt.Errorf("building logger: %w", err)
	}
	return logger, nil
}
