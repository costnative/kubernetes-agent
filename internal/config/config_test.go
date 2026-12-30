package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// inChart is what the chart always sets; a test that leaves one out of its values gets it from here,
// and one that sets it, even to "", overrides it.
var inChart = map[string]string{
	"COSTNATIVE_KUBELET_SERVICE_ACCOUNT": "costnative-agent-kubelet",
	"COSTNATIVE_NAMESPACE":               "costnative",
}

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "config")
	if err != nil {
		panic(err)
	}
	path := filepath.Join(dir, "token")
	if err := os.WriteFile(path, []byte("cf_org_secret\n"), 0o600); err != nil {
		panic(err)
	}
	inChart["COSTNATIVE_CLUSTER_TOKEN_FILE"] = path
	code := m.Run()
	_ = os.RemoveAll(dir)
	os.Exit(code)
}

func env(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		if v, ok := values[key]; ok {
			return v, true
		}
		v, ok := inChart[key]
		return v, ok
	}
}

func TestLoad_ReadsRequiredValuesFromEnvironment(t *testing.T) {
	for key, value := range inChart {
		t.Setenv(key, value)
	}

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if token, err := cfg.ReadToken(); err != nil || token != "cf_org_secret" {
		t.Fatalf("token = %q, %v; want the file's, trimmed", token, err)
	}
	if cfg.BaseURL.String() != DefaultBaseURL {
		t.Errorf("endpoint = %s", cfg.BaseURL)
	}
	if cfg.PollingInterval != 60*time.Second || cfg.DataDir != "/var/lib/agent" || cfg.MetricsPort != 9010 {
		t.Errorf("defaults = %v %q %d", cfg.PollingInterval, cfg.DataDir, cfg.MetricsPort)
	}
	if cfg.CollectNamespaceLabels || cfg.KubeletInsecureSkipVerify || len(cfg.PodAnnotations) != 0 {
		t.Errorf("collection defaults are not the minimum: %+v", cfg)
	}
	if cfg.KubeletServiceAccount != "costnative-agent-kubelet" || cfg.Namespace != "costnative" {
		t.Errorf("kubelet account = %q in %q", cfg.KubeletServiceAccount, cfg.Namespace)
	}
	if cfg.RootCAs != nil {
		t.Errorf("report CAs = %v, want nil so the system pool applies", cfg.RootCAs)
	}
}

// The cluster token travels with every report, so plain http reaches only the machine the agent runs on.
func TestLoad_TakesPlainHTTPOnlyToThisMachine(t *testing.T) {
	for _, raw := range []string{"http://localhost:8080", "http://127.0.0.1:8080", "http://[::1]:8080", "https://receiver.e2e"} {
		cfg, err := load(env(map[string]string{"COSTNATIVE_BASE_URL": raw}))
		if err != nil {
			t.Errorf("%s: %v", raw, err)
		} else if cfg.BaseURL.String() != raw {
			t.Errorf("%s: endpoint = %s", raw, cfg.BaseURL)
		}
	}
	for _, raw := range []string{"http://api.costnative.com", "http://receiver.e2e:8080", "http://localhost.example.com", "ftp://localhost"} {
		if _, err := load(env(map[string]string{"COSTNATIVE_BASE_URL": raw})); err == nil || !strings.Contains(err.Error(), "must use https") {
			t.Errorf("%s: err = %v, want a refusal of plain http", raw, err)
		}
	}
}

func TestLoad_ReadsOptionalValues(t *testing.T) {
	cfg, err := load(env(map[string]string{
		"COSTNATIVE_BASE_URL":                     "https://receiver.e2e:8080/",
		"COSTNATIVE_POLLING_INTERVAL":             "5s",
		"COSTNATIVE_KUBELET_ADDRESS_TYPES":        "Hostname, ExternalIP",
		"COSTNATIVE_KUBELET_INSECURE_SKIP_VERIFY": "true",
		"COSTNATIVE_COLLECT_POD_LABELS":           "app,team",
		"COSTNATIVE_COLLECT_POD_ANNOTATIONS":      "owner",
		"COSTNATIVE_COLLECT_NAMESPACE_LABELS":     "true",
		"COSTNATIVE_PROXY_URL":                    "http://proxy:3128",
		"COSTNATIVE_DATA_DIR":                     "/var/lib/cf",
		"COSTNATIVE_METRICS_PORT":                 "9100",
		"COSTNATIVE_LOG_LEVEL":                    "debug",
		"COSTNATIVE_LOG_FORMAT":                   "console",
	}))
	if err != nil {
		t.Fatalf("load: %v", err)
	}
	if cfg.BaseURL.String() != "https://receiver.e2e:8080" {
		t.Errorf("endpoint = %s", cfg.BaseURL)
	}
	if cfg.PollingInterval != 5*time.Second {
		t.Errorf("interval = %v", cfg.PollingInterval)
	}
	if len(cfg.KubeletAddressTypes) != 2 || cfg.KubeletAddressTypes[0] != corev1.NodeHostName || cfg.KubeletAddressTypes[1] != corev1.NodeExternalIP {
		t.Errorf("address types = %v", cfg.KubeletAddressTypes)
	}
	if !cfg.KubeletInsecureSkipVerify || !cfg.CollectNamespaceLabels {
		t.Errorf("bools = %+v", cfg)
	}
	if strings.Join(cfg.PodLabels, ",") != "app,team" || strings.Join(cfg.PodAnnotations, ",") != "owner" {
		t.Errorf("allowlists = %v %v", cfg.PodLabels, cfg.PodAnnotations)
	}
	if cfg.ProxyURL.String() != "http://proxy:3128" || cfg.DataDir != "/var/lib/cf" || cfg.MetricsPort != 9100 {
		t.Errorf("proxy/dir/port = %v %q %d", cfg.ProxyURL, cfg.DataDir, cfg.MetricsPort)
	}
}

func TestLoad_RejectsInvalidValues(t *testing.T) {
	cases := map[string]map[string]string{
		"missing token":            {"COSTNATIVE_CLUSTER_TOKEN_FILE": ""},
		"empty token file":         {"COSTNATIVE_CLUSTER_TOKEN_FILE": os.DevNull},
		"unreadable token file":    {"COSTNATIVE_CLUSTER_TOKEN_FILE": "/no/such/token"},
		"endpoint scheme":          {"COSTNATIVE_BASE_URL": "ftp://x"},
		"endpoint relative":        {"COSTNATIVE_BASE_URL": "api.costnative.com"},
		"interval not allowed":     {"COSTNATIVE_POLLING_INTERVAL": "20s"},
		"interval without unit":    {"COSTNATIVE_POLLING_INTERVAL": "60"},
		"label pattern":            {"COSTNATIVE_COLLECT_POD_LABELS": "team,app.kubernetes.io/*"},
		"address type":             {"COSTNATIVE_KUBELET_ADDRESS_TYPES": "InternalIP,Bogus"},
		"skip verify":              {"COSTNATIVE_KUBELET_INSECURE_SKIP_VERIFY": "maybe"},
		"eleven annotations":       {"COSTNATIVE_COLLECT_POD_ANNOTATIONS": "a,b,c,d,e,f,g,h,i,j,k"},
		"proxy":                    {"COSTNATIVE_PROXY_URL": "proxy:3128"},
		"metrics port":             {"COSTNATIVE_METRICS_PORT": "70000"},
		"log level":                {"COSTNATIVE_LOG_LEVEL": "trace"},
		"log format":               {"COSTNATIVE_LOG_FORMAT": "text"},
		"namespace labels boolean": {"COSTNATIVE_COLLECT_NAMESPACE_LABELS": "yes please"},
		"no kubelet account":       {"COSTNATIVE_KUBELET_SERVICE_ACCOUNT": ""},
		"no namespace":             {"COSTNATIVE_NAMESPACE": ""},
		"kubelet account name":     {"COSTNATIVE_KUBELET_SERVICE_ACCOUNT": "Not_A_Name"},
		"namespace name":           {"COSTNATIVE_NAMESPACE": "a.b"},
	}
	for name, override := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := load(env(override))
			for variable := range override {
				if err == nil || !strings.Contains(err.Error(), variable) {
					t.Fatalf("err = %v, want one naming %s", err, variable)
				}
			}
		})
	}
}

// The chart's schema allows ten annotation keys, so an agent given exactly ten must start.
func TestLoad_AcceptsTheMostAllowedAnnotations(t *testing.T) {
	cases := map[string]string{
		"ten keys":                         "a,b,c,d,e,f,g,h,i,j",
		"ten keys with spaces and a blank": " a, b,c,,d,e,f,g,h,i,j, ",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			cfg, err := load(env(map[string]string{"COSTNATIVE_COLLECT_POD_ANNOTATIONS": raw}))
			if err != nil {
				t.Fatalf("COSTNATIVE_COLLECT_POD_ANNOTATIONS=%q: %v", raw, err)
			}
			if got := strings.Join(cfg.PodAnnotations, ","); got != "a,b,c,d,e,f,g,h,i,j" {
				t.Errorf("PodAnnotations = %q, want a,b,c,d,e,f,g,h,i,j", got)
			}
		})
	}
}

// The interval is a duration, whichever way it is written.
func TestLoad_ReadsThePollingInterval(t *testing.T) {
	for raw, want := range map[string]time.Duration{"": 60 * time.Second, "5s": 5 * time.Second, "30s": 30 * time.Second, "60s": 60 * time.Second, "1m": 60 * time.Second} {
		cfg, err := load(env(map[string]string{"COSTNATIVE_POLLING_INTERVAL": raw}))
		if err != nil || cfg.PollingInterval != want {
			t.Errorf("COSTNATIVE_POLLING_INTERVAL=%q: got %+v, %v; want %s", raw, cfg, err, want)
		}
	}
}

// No list at all and * both send every label, and an empty list sends none, so a chart that turns
// labels off never turns them all on.
func TestLoad_ReadsThePodLabels(t *testing.T) {
	cfg, err := load(env(nil))
	if err != nil || cfg.PodLabels != nil {
		t.Fatalf("unset: PodLabels = %#v, %v; want nil for every label", cfg.PodLabels, err)
	}
	for raw, want := range map[string][]string{"*": nil, " * ": nil, "team,*": nil, "": {}, " , ": {}, "team, app": {"team", "app"}} {
		cfg, err := load(env(map[string]string{"COSTNATIVE_COLLECT_POD_LABELS": raw}))
		if err != nil {
			t.Fatalf("%q: %v", raw, err)
		}
		if !reflect.DeepEqual(cfg.PodLabels, want) {
			t.Errorf("COSTNATIVE_COLLECT_POD_LABELS=%q: PodLabels = %#v, want %#v", raw, cfg.PodLabels, want)
		}
	}
}

func TestLoad_ReadsTheContainerMemoryLimit(t *testing.T) {
	base := map[string]string{}
	cfg, err := load(env(base))
	if err != nil || cfg.MemoryLimitBytes != 0 || cfg.GoMemoryLimit() != 0 {
		t.Fatalf("unset limit = %d, soft %d, %v; want none", cfg.MemoryLimitBytes, cfg.GoMemoryLimit(), err)
	}
	base["COSTNATIVE_MEMORY_LIMIT"] = "268435456"
	cfg, err = load(env(base))
	if err != nil || cfg.MemoryLimitBytes != 256<<20 || cfg.GoMemoryLimit() != 192<<20 {
		t.Fatalf("limit = %d, soft %d, %v; want 256 MiB and a 192 MiB soft limit", cfg.MemoryLimitBytes, cfg.GoMemoryLimit(), err)
	}
	for _, bad := range []string{"256Mi", "0", "-1", "lots"} {
		base["COSTNATIVE_MEMORY_LIMIT"] = bad
		if _, err := load(env(base)); err == nil || !strings.Contains(err.Error(), "COSTNATIVE_MEMORY_LIMIT") {
			t.Errorf("COSTNATIVE_MEMORY_LIMIT=%q: err = %v, want it refused", bad, err)
		}
	}
}

func TestLoad_ReadsTheAPIRateAndOwnerCacheSize(t *testing.T) {
	base := map[string]string{}
	cfg, err := load(env(base))
	if err != nil || cfg.KubeAPIQPS != DefaultKubeAPIQPS || cfg.KubeAPIBurst != DefaultKubeAPIBurst || cfg.OwnerCacheSize != DefaultOwnerCacheSize {
		t.Fatalf("defaults = %d %d %d, %v", cfg.KubeAPIQPS, cfg.KubeAPIBurst, cfg.OwnerCacheSize, err)
	}
	set := map[string]string{"COSTNATIVE_KUBE_API_QPS": "20", "COSTNATIVE_KUBE_API_BURST": "40", "COSTNATIVE_OWNER_CACHE_SIZE": "5000"}
	for k, v := range set {
		base[k] = v
	}
	cfg, err = load(env(base))
	if err != nil || cfg.KubeAPIQPS != 20 || cfg.KubeAPIBurst != 40 || cfg.OwnerCacheSize != 5000 {
		t.Fatalf("set = %d %d %d, %v", cfg.KubeAPIQPS, cfg.KubeAPIBurst, cfg.OwnerCacheSize, err)
	}
	for name, override := range map[string]map[string]string{
		"qps zero":           {"COSTNATIVE_KUBE_API_QPS": "0"},
		"qps too high":       {"COSTNATIVE_KUBE_API_QPS": "1001"},
		"qps not a number":   {"COSTNATIVE_KUBE_API_QPS": "fast"},
		"burst below qps":    {"COSTNATIVE_KUBE_API_BURST": "10"},
		"burst not a number": {"COSTNATIVE_KUBE_API_BURST": "x"},
		"cache too small":    {"COSTNATIVE_OWNER_CACHE_SIZE": "99"},
		"cache too large":    {"COSTNATIVE_OWNER_CACHE_SIZE": "1000001"},
		"cache not a number": {"COSTNATIVE_OWNER_CACHE_SIZE": "lots"},
	} {
		values := map[string]string{}
		for k, v := range base {
			values[k] = v
		}
		for k, v := range override {
			values[k] = v
		}
		if _, err := load(env(values)); err == nil {
			t.Errorf("%s: accepted %v", name, override)
		}
	}
}

func TestLoad_ReadsTheScrapeConcurrency(t *testing.T) {
	base := map[string]string{}
	if cfg, err := load(env(base)); err != nil || cfg.ScrapeConcurrency != 20 {
		t.Fatalf("default = %v, %v; want 20", cfg, err)
	}
	base["COSTNATIVE_SCRAPE_CONCURRENCY"] = "50"
	if cfg, err := load(env(base)); err != nil || cfg.ScrapeConcurrency != 50 {
		t.Fatalf("set = %v, %v; want 50", cfg, err)
	}
	for _, bad := range []string{"0", "201", "many"} {
		base["COSTNATIVE_SCRAPE_CONCURRENCY"] = bad
		if _, err := load(env(base)); err == nil {
			t.Errorf("COSTNATIVE_SCRAPE_CONCURRENCY=%q accepted", bad)
		}
	}
}

// Claim labels are a tenant's to set, so the agent lists claims only when the owner opts in.
func TestParse_CollectVolumeClaimLabels(t *testing.T) {
	for raw, want := range map[string]bool{"": false, "false": false, "true": true, "1": true} {
		t.Run(raw, func(t *testing.T) {
			cfg, err := load(env(map[string]string{"COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS": raw}))
			if err != nil {
				t.Fatal(err)
			}
			if cfg.CollectVolumeClaimLabels != want {
				t.Errorf("COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS=%q gives %v, want %v", raw, cfg.CollectVolumeClaimLabels, want)
			}
		})
	}
	if _, err := load(env(map[string]string{"COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS": "yes please"})); err == nil ||
		!strings.Contains(err.Error(), "COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS") {
		t.Fatalf("err = %v, want one naming COSTNATIVE_COLLECT_VOLUME_CLAIM_LABELS", err)
	}
}

// caPEM is a self-signed CA certificate in PEM, standing in for a TLS-inspecting proxy's CA.
func caPEM(t *testing.T) (*x509.Certificate, []byte) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "Corporate Inspection CA"},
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
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return cert, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

func writeFile(t *testing.T, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoad_ReadsTheCAFileIntoTheSystemPool(t *testing.T) {
	ca, pemBytes := caPEM(t)
	cfg, err := load(env(map[string]string{"COSTNATIVE_CA_FILE": writeFile(t, pemBytes)}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.RootCAs == nil {
		t.Fatal("report CAs = nil, want the system pool plus the file's certificate")
	}
	if _, err := ca.Verify(x509.VerifyOptions{Roots: cfg.RootCAs}); err != nil {
		t.Errorf("the file's CA does not verify against the pool: %v", err)
	}
	system, err := x509.SystemCertPool()
	if err != nil {
		t.Fatal(err)
	}
	system.AddCert(ca)
	if !cfg.RootCAs.Equal(system) {
		t.Error("the pool is not the system pool plus the file's certificate")
	}
}

func TestLoad_RefusesAMissingOrUnreadableCAFile(t *testing.T) {
	for name, path := range map[string]string{
		"missing":    filepath.Join(t.TempDir(), "missing.crt"),
		"unreadable": t.TempDir(),
	} {
		t.Run(name, func(t *testing.T) {
			_, err := load(env(map[string]string{"COSTNATIVE_CA_FILE": path}))
			if err == nil || !strings.Contains(err.Error(), "COSTNATIVE_CA_FILE") || !strings.Contains(err.Error(), path) {
				t.Fatalf("err = %v, want one naming COSTNATIVE_CA_FILE and %s", err, path)
			}
		})
	}
}

func TestLoad_RefusesACAFileWithoutCertificates(t *testing.T) {
	const content = "-----BEGIN PRIVATE KEY-----\nc2VjcmV0LWtleS1tYXRlcmlhbA==\n-----END PRIVATE KEY-----\n"
	path := writeFile(t, []byte(content))
	_, err := load(env(map[string]string{"COSTNATIVE_CA_FILE": path}))
	if err == nil || !strings.Contains(err.Error(), "COSTNATIVE_CA_FILE") || !strings.Contains(err.Error(), path) {
		t.Fatalf("err = %v, want one naming COSTNATIVE_CA_FILE and %s", err, path)
	}
	if strings.Contains(err.Error(), "c2VjcmV0") || strings.Contains(err.Error(), "PRIVATE KEY") {
		t.Errorf("err = %v, which shows the file's content", err)
	}
}

func TestLoad_ReportsASystemPoolItCannotLoad(t *testing.T) {
	original := systemCertPool
	t.Cleanup(func() { systemCertPool = original })
	systemCertPool = func() (*x509.CertPool, error) { return nil, errors.New("no system roots") }
	_, pemBytes := caPEM(t)
	path := writeFile(t, pemBytes)
	_, err := load(env(map[string]string{"COSTNATIVE_CA_FILE": path}))
	if err == nil || !strings.Contains(err.Error(), "COSTNATIVE_CA_FILE") || !strings.Contains(err.Error(), "no system roots") {
		t.Fatalf("err = %v, want one naming COSTNATIVE_CA_FILE and the cause", err)
	}
}

// A proxy URL can carry credentials, and without a scheme url.Parse reads them as the host's
// password, so the error names the variable and never echoes the value. A value url.Parse rejects
// outright (an unclosed IPv6 host) is in the list too, because url.Parse's own error quotes the
// whole value.
func TestLoad_ProxyErrorNeverShowsTheValue(t *testing.T) {
	for _, raw := range []string{"user:s3cr3t-pass@proxy:3128", "ftp://user:s3cr3t-pass@proxy:3128", "http://user:s3cr3t-pass@", "http://user:s3cr3t-pass@[::1"} {
		t.Run(raw, func(t *testing.T) {
			_, err := load(env(map[string]string{"COSTNATIVE_PROXY_URL": raw}))
			if err == nil || !strings.Contains(err.Error(), "COSTNATIVE_PROXY_URL") {
				t.Fatalf("err = %v, want one naming COSTNATIVE_PROXY_URL", err)
			}
			if strings.Contains(err.Error(), "s3cr3t") || strings.Contains(err.Error(), "user") {
				t.Errorf("err = %v, which shows the proxy's credentials", err)
			}
		})
	}
}
