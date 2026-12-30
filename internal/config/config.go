// Package config reads the agent's configuration from COSTNATIVE_* environment variables.
package config

import (
	"crypto/x509"
	"errors"
	"fmt"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	DefaultBaseURL           = "https://api.costnative.com"
	DefaultDataDir           = "/var/lib/agent"
	DefaultMetricsPort       = 9010
	DefaultPollingInterval   = 60 * time.Second
	MaxPodAnnotations        = 10
	MaxAnnotationValueChars  = 100
	DefaultKubeAPIQPS        = 50
	DefaultKubeAPIBurst      = 100
	DefaultOwnerCacheSize    = 20000
	DefaultScrapeConcurrency = 20
	maxScrapeConcurrency     = 200
	maxKubeAPIQPS            = 1000
	minOwnerCacheSize        = 100
	maxOwnerCacheSize        = 1000000
	// everyLabel in COSTNATIVE_COLLECT_POD_LABELS sends every pod label.
	everyLabel = "*"
)

// DefaultKubeletAddressTypes is the order a node's addresses are tried in to reach its kubelet.
var DefaultKubeletAddressTypes = []corev1.NodeAddressType{
	corev1.NodeInternalIP,
	corev1.NodeInternalDNS,
	corev1.NodeHostName,
	corev1.NodeExternalIP,
	corev1.NodeExternalDNS,
}

var (
	pollingIntervals  = []time.Duration{5 * time.Second, 10 * time.Second, 15 * time.Second, 30 * time.Second, 60 * time.Second}
	knownAddressTypes = map[string]corev1.NodeAddressType{
		string(corev1.NodeHostName):    corev1.NodeHostName,
		string(corev1.NodeInternalIP):  corev1.NodeInternalIP,
		string(corev1.NodeInternalDNS): corev1.NodeInternalDNS,
		string(corev1.NodeExternalIP):  corev1.NodeExternalIP,
		string(corev1.NodeExternalDNS): corev1.NodeExternalDNS,
	}
)

// Config is the complete agent configuration.
type Config struct {
	// TokenFile holds the cluster token and is read before each request, so a rotated Secret reaches
	// the agent without a restart.
	TokenFile                 string
	BaseURL                   *url.URL
	PollingInterval           time.Duration
	KubeletAddressTypes       []corev1.NodeAddressType
	KubeletInsecureSkipVerify bool
	// PodLabels are the pod label keys to send. Nil sends every label, an empty list none.
	PodLabels              []string
	PodAnnotations         []string
	CollectNamespaceLabels bool
	// CollectVolumeClaimLabels sends each bound volume's claim labels, which takes listing every claim.
	CollectVolumeClaimLabels bool
	ProxyURL                 *url.URL
	// RootCAs is the system pool plus COSTNATIVE_CA_FILE's certificates, trusted for
	// report and /v1/me traffic only; nil when the file is not set, so the system pool applies.
	RootCAs *x509.CertPool
	// KubeletServiceAccount names the service account, in Namespace, whose token the agent requests
	// for its kubelet scrapes, so kubelets never see the agent's own token.
	KubeletServiceAccount string
	// Namespace is the agent's own namespace.
	Namespace   string
	DataDir     string
	MetricsPort int
	// KubeAPIQPS and KubeAPIBurst bound the agent's requests to the Kubernetes API server.
	KubeAPIQPS   int
	KubeAPIBurst int
	// ScrapeConcurrency is the most kubelets scraped at once.
	ScrapeConcurrency int
	// OwnerCacheSize is how many resolved ReplicaSet and Job owners the agent remembers.
	OwnerCacheSize int
	// MemoryLimitBytes is the container's memory limit, which the chart passes in. Zero when unset.
	MemoryLimitBytes int64
	LogLevel         string
	LogFormat        string
}

// GoMemoryLimit is the soft limit the Go runtime keeps the agent's memory under: three quarters of
// the container's limit, leaving the rest for what the runtime holds outside the heap. Zero means
// no limit.
func (c *Config) GoMemoryLimit() int64 {
	return c.MemoryLimitBytes / 4 * 3
}

// ReadToken is the cluster token as it is now.
func (c *Config) ReadToken() (string, error) {
	data, err := os.ReadFile(c.TokenFile)
	if err != nil {
		return "", fmt.Errorf("COSTNATIVE_CLUSTER_TOKEN_FILE: %w", err)
	}
	token := strings.TrimSpace(string(data))
	if token == "" {
		return "", fmt.Errorf("COSTNATIVE_CLUSTER_TOKEN_FILE: %s is empty", c.TokenFile)
	}
	return token, nil
}

// Load reads the configuration from the process environment.
func Load() (*Config, error) {
	return load(os.LookupEnv)
}

func load(lookup func(string) (string, bool)) (*Config, error) {
	get := func(key string) string {
		v, _ := lookup(key)
		return strings.TrimSpace(v)
	}

	var errs []error
	cfg := &Config{
		TokenFile: get("COSTNATIVE_CLUSTER_TOKEN_FILE"),
		DataDir:   orDefault(get("COSTNATIVE_DATA_DIR"), DefaultDataDir),
		LogLevel:  orDefault(get("COSTNATIVE_LOG_LEVEL"), "info"),
		LogFormat: orDefault(get("COSTNATIVE_LOG_FORMAT"), "json"),
	}

	if cfg.TokenFile == "" {
		errs = append(errs, errors.New("COSTNATIVE_CLUSTER_TOKEN_FILE is required: set clusterToken or existingSecret.name in the chart"))
	} else if _, err := cfg.ReadToken(); err != nil {
		errs = append(errs, err)
	}

	endpoint, err := parseEndpoint(orDefault(get("COSTNATIVE_BASE_URL"), DefaultBaseURL))
	if err != nil {
		errs = append(errs, err)
	}
	cfg.BaseURL = endpoint

	cfg.PollingInterval = DefaultPollingInterval
	if raw := get("COSTNATIVE_POLLING_INTERVAL"); raw != "" {
		interval, err := time.ParseDuration(raw)
		if err != nil || !slices.Contains(pollingIntervals, interval) {
			errs = append(errs, fmt.Errorf("COSTNATIVE_POLLING_INTERVAL %q must be one of 5s, 10s, 15s, 30s or 60s", raw))
		} else {
			cfg.PollingInterval = interval
		}
	}

	cfg.KubeletAddressTypes = DefaultKubeletAddressTypes
	if raw := get("COSTNATIVE_KUBELET_ADDRESS_TYPES"); raw != "" {
		types, err := parseAddressTypes(raw)
		if err != nil {
			errs = append(errs, err)
		} else {
			cfg.KubeletAddressTypes = types
		}
	}

	if cfg.KubeletInsecureSkipVerify, err = parseBool("COSTNATIVE_KUBELET_INSECURE_SKIP_VERIFY", get("COSTNATIVE_KUBELET_INSECURE_SKIP_VERIFY")); err != nil {
		errs = append(errs, err)
	}
	if cfg.CollectNamespaceLabels, err = parseBool("COSTNATIVE_COLLECT_NAMESPACE_LABELS", get("COSTNATIVE_COLLECT_NAMESPACE_LABELS")); err != nil {
		errs = append(errs, err)
	}
	if cfg.CollectVolumeClaimLabels, err = parseBool("COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS", get("COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS")); err != nil {
		errs = append(errs, err)
	}

	if raw, set := lookup("COSTNATIVE_COLLECT_POD_LABELS"); set {
		if cfg.PodLabels, err = parsePodLabels(raw); err != nil {
			errs = append(errs, err)
		}
	}
	cfg.PodAnnotations = splitList(get("COSTNATIVE_COLLECT_POD_ANNOTATIONS"))
	if len(cfg.PodAnnotations) > MaxPodAnnotations {
		errs = append(errs, fmt.Errorf("COSTNATIVE_COLLECT_POD_ANNOTATIONS names %d keys; at most %d are allowed", len(cfg.PodAnnotations), MaxPodAnnotations))
	}

	if raw := get("COSTNATIVE_PROXY_URL"); raw != "" {
		proxy, err := url.Parse(raw)
		if err != nil || proxy.Host == "" || (proxy.Scheme != "http" && proxy.Scheme != "https") {
			// The value may carry the proxy's credentials, which a value without a scheme parses as
			// a password, so neither it nor the parse error that quotes it is shown.
			errs = append(errs, errors.New("COSTNATIVE_PROXY_URL must be an http:// or https:// URL with a host; its value is not shown, as it may hold credentials"))
		} else {
			cfg.ProxyURL = proxy
		}
	}
	if path := get("COSTNATIVE_CA_FILE"); path != "" {
		pool, err := rootCAs(path)
		if err != nil {
			errs = append(errs, err)
		} else {
			cfg.RootCAs = pool
		}
	}

	// Required, because the agent's own token, which reads every pod, must not go to kubelets.
	cfg.KubeletServiceAccount = get("COSTNATIVE_KUBELET_SERVICE_ACCOUNT")
	cfg.Namespace = get("COSTNATIVE_NAMESPACE")
	if err := checkName("COSTNATIVE_KUBELET_SERVICE_ACCOUNT", cfg.KubeletServiceAccount, validation.IsDNS1123Subdomain); err != nil {
		errs = append(errs, err)
	}
	if err := checkName("COSTNATIVE_NAMESPACE", cfg.Namespace, validation.IsDNS1123Label); err != nil {
		errs = append(errs, err)
	}

	cfg.MetricsPort = DefaultMetricsPort
	if raw := get("COSTNATIVE_METRICS_PORT"); raw != "" {
		port, err := strconv.Atoi(raw)
		if err != nil || port < 1 || port > 65535 {
			errs = append(errs, fmt.Errorf("COSTNATIVE_METRICS_PORT %q must be a port number", raw))
		} else {
			cfg.MetricsPort = port
		}
	}

	cfg.KubeAPIQPS = DefaultKubeAPIQPS
	if raw := get("COSTNATIVE_KUBE_API_QPS"); raw != "" {
		qps, err := strconv.Atoi(raw)
		if err != nil || qps < 1 || qps > maxKubeAPIQPS {
			errs = append(errs, fmt.Errorf("COSTNATIVE_KUBE_API_QPS %q must be a whole number from 1 to %d", raw, maxKubeAPIQPS))
		} else {
			cfg.KubeAPIQPS = qps
		}
	}
	cfg.KubeAPIBurst = max(DefaultKubeAPIBurst, cfg.KubeAPIQPS)
	if raw := get("COSTNATIVE_KUBE_API_BURST"); raw != "" {
		burst, err := strconv.Atoi(raw)
		if err != nil || burst < cfg.KubeAPIQPS {
			errs = append(errs, fmt.Errorf("COSTNATIVE_KUBE_API_BURST %q must be a whole number no lower than COSTNATIVE_KUBE_API_QPS (%d)", raw, cfg.KubeAPIQPS))
		} else {
			cfg.KubeAPIBurst = burst
		}
	}
	cfg.ScrapeConcurrency = DefaultScrapeConcurrency
	if raw := get("COSTNATIVE_SCRAPE_CONCURRENCY"); raw != "" {
		n, err := strconv.Atoi(raw)
		if err != nil || n < 1 || n > maxScrapeConcurrency {
			errs = append(errs, fmt.Errorf("COSTNATIVE_SCRAPE_CONCURRENCY %q must be a whole number from 1 to %d", raw, maxScrapeConcurrency))
		} else {
			cfg.ScrapeConcurrency = n
		}
	}
	cfg.OwnerCacheSize = DefaultOwnerCacheSize
	if raw := get("COSTNATIVE_OWNER_CACHE_SIZE"); raw != "" {
		size, err := strconv.Atoi(raw)
		if err != nil || size < minOwnerCacheSize || size > maxOwnerCacheSize {
			errs = append(errs, fmt.Errorf("COSTNATIVE_OWNER_CACHE_SIZE %q must be a whole number from %d to %d", raw, minOwnerCacheSize, maxOwnerCacheSize))
		} else {
			cfg.OwnerCacheSize = size
		}
	}

	if raw := get("COSTNATIVE_MEMORY_LIMIT"); raw != "" {
		limit, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || limit <= 0 {
			errs = append(errs, fmt.Errorf("COSTNATIVE_MEMORY_LIMIT %q must be a number of bytes", raw))
		} else {
			cfg.MemoryLimitBytes = limit
		}
	}

	switch cfg.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		errs = append(errs, fmt.Errorf("COSTNATIVE_LOG_LEVEL %q must be debug, info, warn or error", cfg.LogLevel))
	}
	switch cfg.LogFormat {
	case "json", "console":
	default:
		errs = append(errs, fmt.Errorf("COSTNATIVE_LOG_FORMAT %q must be json or console", cfg.LogFormat))
	}

	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return cfg, nil
}

func parseEndpoint(raw string) (*url.URL, error) {
	u, err := url.Parse(strings.TrimRight(raw, "/"))
	if err != nil || u.Host == "" {
		return nil, fmt.Errorf("COSTNATIVE_BASE_URL %q must be an absolute URL", raw)
	}
	if u.Scheme == "https" || (u.Scheme == "http" && slices.Contains([]string{"localhost", "127.0.0.1", "::1"}, u.Hostname())) {
		return u, nil
	}
	return nil, fmt.Errorf("COSTNATIVE_BASE_URL %q must use https, because the cluster token travels with every report; "+
		"plain http is allowed only for localhost, 127.0.0.1 and ::1", raw)
}

func parseAddressTypes(raw string) ([]corev1.NodeAddressType, error) {
	var types []corev1.NodeAddressType
	for _, name := range splitList(raw) {
		t, ok := knownAddressTypes[name]
		if !ok {
			return nil, fmt.Errorf("COSTNATIVE_KUBELET_ADDRESS_TYPES: unknown address type %q (use Hostname, InternalDNS, InternalIP, ExternalDNS, ExternalIP)", name)
		}
		types = append(types, t)
	}
	if len(types) == 0 {
		return nil, errors.New("COSTNATIVE_KUBELET_ADDRESS_TYPES names no address type")
	}
	return types, nil
}

// parsePodLabels reads the pod label keys to send: nil for every label, when "*" is among them.
func parsePodLabels(raw string) ([]string, error) {
	keys := splitList(raw)
	for _, key := range keys {
		if key != everyLabel && strings.Contains(key, "*") {
			return nil, fmt.Errorf("COSTNATIVE_COLLECT_POD_LABELS: %q is not a label key; only * alone stands for every label", key)
		}
	}
	if slices.Contains(keys, everyLabel) {
		return nil, nil
	}
	return append([]string{}, keys...), nil
}

func parseBool(key, raw string) (bool, error) {
	if raw == "" {
		return false, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return false, fmt.Errorf("%s %q must be true or false", key, raw)
	}
	return v, nil
}

func splitList(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if part = strings.TrimSpace(part); part != "" {
			out = append(out, part)
		}
	}
	return out
}

func orDefault(v, fallback string) string {
	if v == "" {
		return fallback
	}
	return v
}

// systemCertPool is x509.SystemCertPool, replaced in tests.
var systemCertPool = x509.SystemCertPool

// rootCAs is the system pool plus the certificates in the PEM file at path. Its errors name
// the file and never its content, which may be a key mounted by mistake.
func rootCAs(path string) (*x509.CertPool, error) {
	data, err := os.ReadFile(path) //nolint:gosec // the path is the operator's own setting
	if err != nil {
		return nil, fmt.Errorf("COSTNATIVE_CA_FILE %s cannot be read: %w", path, err)
	}
	pool, err := systemCertPool()
	if err != nil {
		return nil, fmt.Errorf("COSTNATIVE_CA_FILE %s: loading the system certificates to add it to: %w", path, err)
	}
	if !pool.AppendCertsFromPEM(data) {
		return nil, fmt.Errorf("COSTNATIVE_CA_FILE %s holds no PEM certificate", path)
	}
	return pool, nil
}

// checkName holds a variable the chart sets to a Kubernetes object name.
func checkName(key, value string, valid func(string) []string) error {
	if value == "" {
		return fmt.Errorf("%s is required; the chart sets it", key)
	}
	if problems := valid(value); len(problems) > 0 {
		return fmt.Errorf("%s %q is not a valid name: %s", key, value, strings.Join(problems, "; "))
	}
	return nil
}
