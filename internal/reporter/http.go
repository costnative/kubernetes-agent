// Package reporter posts buffered reports to POST {endpoint}/v1/kubernetes/reports, and reads the
// token it posts them with from GET {endpoint}/v1/me.
package reporter

import (
	"bytes"
	"cmp"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	v1 "github.com/costnative/kubernetes-agent/api/v1"
	"github.com/costnative/kubernetes-agent/internal/storage"
)

const (
	reportsPath    = "/v1/kubernetes/reports"
	requestTimeout = 30 * time.Second
	maxErrorBody   = 64 << 10
	// maxProblemMessage is in bytes, so a refusal stays one readable log line.
	maxProblemMessage = 300
)

// Outcome is what the sender does with a report after one attempt.
type Outcome int

const (
	// Accepted: the API answered 202 with the id it stored the report under; remove it.
	Accepted Outcome = iota
	// Rejected: the API refused this report for good (400, 409, 410, 413, in its own error document
	// that says a repeat cannot succeed); remove it. The sender keeps one whose window_end it refused
	// as in the future (Result.refusedAsFuture).
	Rejected
	// Kept: this report was refused, by a proxy in the way or with a refusal the API marks
	// retryable; keep it, try the later ones, and send it again after the backoff.
	Kept
	// Unauthorized: the token was refused (401, 403), so every report would be. Keep them and back
	// off: the refusal can come from a proxy, and a fixed token is read before the next send.
	Unauthorized
	// Retry: a transient failure (network, 429, 5xx) or an answer that is not the API's (a 2xx other
	// than its 202, a redirect); keep the report and back off, at least as long as the API's
	// Retry-After asks.
	Retry
)

// Result is one attempt's outcome and what the API said.
type Result struct {
	Outcome Outcome
	Status  int
	Message string
	ID      string
	// FromAPI says the refusal is the API's own error document, not an answer of something between
	// the agent and the API.
	FromAPI bool
	// Refused names the fields the API refused, when it said which.
	Refused []string
	// RetryAfter is how long the API asked the agent to wait, from its Retry-After header.
	RetryAfter time.Duration
	// ServerTime is the response's Date, zero when it has none or it cannot be read.
	ServerTime time.Time
	// ClockAhead is how far this node's clock ran ahead of ServerTime when the request was sent, or 0.
	ClockAhead time.Duration
}

// Client sends reports.
type Client struct {
	// base is the endpoint every path is under; url is the reports path under it.
	base      string
	url       string
	token     TokenSource
	userAgent string
	http      *http.Client
	now       func() time.Time
}

// TokenSource returns the cluster token to send now. The client asks before each request.
type TokenSource func() (string, error)

// NewClient builds a client for endpoint. proxy, when set, carries only report traffic; otherwise
// the standard proxy environment variables apply. rootCAs, when set, is the only pool the API's
// certificate is verified against; nil means the system pool.
func NewClient(endpoint *url.URL, token TokenSource, version string, proxy *url.URL, rootCAs *x509.CertPool) *Client {
	transport := http.DefaultTransport.(*http.Transport).Clone()
	if proxy != nil {
		transport.Proxy = http.ProxyURL(proxy)
	}
	if rootCAs != nil {
		transport.TLSClientConfig = &tls.Config{RootCAs: rootCAs, MinVersion: tls.VersionTLS12}
	}
	base := strings.TrimRight(endpoint.String(), "/")
	return &Client{
		base:      base,
		url:       base + reportsPath,
		token:     token,
		userAgent: "costnative-kubernetes-agent/" + version,
		http: &http.Client{
			Transport: transport,
			Timeout:   requestTimeout,
			// The API never redirects. Followed, a proxy's redirect to its sign-in page would turn the
			// POST into a GET and hide the 3xx behind that page's 200.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
		now: time.Now,
	}
}

// Send posts one gzip report body.
func (c *Client) Send(ctx context.Context, gzipBody []byte) Result {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(gzipBody))
	if err != nil {
		return Result{Outcome: Retry, Message: fmt.Sprintf("building request: %v", err)}
	}
	token, err := c.token()
	if err != nil {
		return Result{Outcome: Retry, Message: err.Error()}
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("User-Agent", c.userAgent)

	sent := c.now()
	resp, err := c.http.Do(req)
	if err != nil {
		return Result{Outcome: Retry, Message: fmt.Sprintf("POST %s: %v", c.url, err)}
	}
	defer func() { _ = resp.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))

	res := Result{Status: resp.StatusCode}
	if at, err := http.ParseTime(resp.Header.Get("Date")); err == nil {
		res.ServerTime = at
		res.ClockAhead = max(sent.Sub(at).Round(time.Second), 0)
	}
	// A success alone proves nothing: a proxy that inspects TLS answers its block or sign-in page with
	// 200, and a report deleted on that is usage nobody can recover.
	if resp.StatusCode == http.StatusAccepted {
		var accepted v1.ReportAccepted
		if json.Unmarshal(body, &accepted) == nil && accepted.ID != "" {
			res.Outcome, res.ID = Accepted, accepted.ID
			return res
		}
	}
	c.classify(&res, resp, body)
	return res
}

// classify sets the outcome of an answer that is not the success asked for, and what it said. A report
// is dropped only on a refusal that repeats for it and that the API itself gave: usage dropped on a
// proxy's 400 or 413 cannot be recovered. The 422 the API answers for a schema_version it does not read
// yet is retried, so a report sent before the API that reads it is deployed is kept until then.
func (c *Client) classify(res *Result, resp *http.Response, body []byte) {
	// Every error the API answers carries a code and says whether a repeat can succeed, as retryable
	// or as isRetryable depending on its release. An agent that knew one word alone would resend a
	// report the other release refused for good until the report ages out.
	var p struct {
		v1.Problem
		Code        string `json:"code"`
		Retryable   *bool  `json:"retryable"`
		IsRetryable *bool  `json:"isRetryable"`
	}
	var retryable *bool
	if json.Unmarshal(body, &p) == nil {
		retryable = cmp.Or(p.IsRetryable, p.Retryable)
		res.FromAPI = p.Code != "" && retryable != nil
		for _, e := range p.Errors {
			if field := e.Refused(); field != "" {
				res.Refused = append(res.Refused, field)
			}
		}
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden:
		res.Outcome = Unauthorized
	case http.StatusBadRequest, http.StatusConflict, http.StatusGone, http.StatusRequestEntityTooLarge:
		res.Outcome = Kept
		if res.FromAPI && !*retryable {
			res.Outcome = Rejected
		}
	default:
		res.Outcome = Retry
	}
	if res.Outcome != Rejected {
		res.RetryAfter = retryAfter(resp.Header.Get("Retry-After"), c.now())
	}
	res.Message = problemMessage(p.Problem, body)
}

// refusedAsFuture reports whether a 400 refusing window_end is the API's "in the future" refusal of
// a window ending at windowEnd, which it takes once its clock passes that end. That refusal implies
// windowEnd lies beyond the API's clock, so its Date; any other window_end refusal stops being
// retried once the Date passes windowEnd, minutes at most.
func (r Result) refusedAsFuture(windowEnd time.Time) bool {
	return r.Status == http.StatusBadRequest && !r.ServerTime.IsZero() &&
		refused(r.Refused, "windowEnd") && windowEnd.After(r.ServerTime)
}

// retryAfter reads a Retry-After value, delay-seconds or an HTTP date, as a wait from now. A value
// it cannot read, or one already past, is no wait.
func retryAfter(value string, now time.Time) time.Duration {
	if value == "" {
		return 0
	}
	if seconds, err := strconv.Atoi(value); err == nil {
		return time.Duration(max(seconds, 0)) * time.Second
	}
	if at, err := http.ParseTime(value); err == nil {
		return max(at.Sub(now), 0)
	}
	return 0
}

func problemMessage(p v1.Problem, body []byte) string {
	parts := make([]string, 0, 2)
	for _, s := range []string{p.Title, p.Detail} {
		if s != "" {
			parts = append(parts, s)
		}
	}
	reasons := make([]string, 0, len(p.Errors))
	for _, e := range p.Errors {
		if e.Reason == "" {
			continue
		}
		reason := e.Reason
		if field := e.Refused(); field != "" {
			reason = field + ": " + reason
		}
		reasons = append(reasons, reason)
	}
	if len(reasons) > 0 {
		parts = append(parts, strings.Join(reasons, "; "))
	}
	text := strings.Join(parts, ": ")
	if text == "" {
		text = strings.TrimSpace(string(body))
	}
	return firstRunes(text, maxProblemMessage)
}

// firstRunes is text, or as many of its first characters as fit in limit bytes.
func firstRunes(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	for limit > 0 && !utf8.RuneStart(text[limit]) {
		limit--
	}
	return text[:limit]
}

// Advice is the log line's next step for a refusal.
func Advice(res Result) string {
	// The API answers a report with 202 or an error, so a success or a redirect that is retried is
	// something else's.
	notAnError := res.Outcome == Retry && res.Status >= 200 && res.Status < 400
	if notAnError || !res.FromAPI && (res.Outcome == Kept || res.Outcome == Unauthorized) {
		return "the answer is not Costnative's: a proxy or firewall between the agent and the API answered the request; allow it to reach the API; the report is kept and retried with backoff"
	}
	switch res.Status {
	case http.StatusUnauthorized:
		return "the token is not valid: it may have been revoked, or created by an account that is now disabled or deleted; use New token on the cluster in Costnative, put the new token in clusterToken (or in the Secret existingSecret names), then revoke the old one; buffered reports are kept and sent then"
	case http.StatusForbidden:
		return "the token is not this cluster's token: use New token on the cluster in Costnative, and put that token in clusterToken (or in the Secret existingSecret names); buffered reports are kept and sent then"
	case http.StatusConflict:
		if res.Outcome == Kept {
			return "another change to this cluster in Costnative overlapped the report; retrying with backoff"
		}
		return "another agent instance reports this cluster for an overlapping window: run one agent per cluster, each with its own cluster's token"
	case http.StatusGone:
		return "this cluster was deleted in Costnative: add it again with Add cluster on the Kubernetes page, and install its new token, or uninstall the agent"
	case http.StatusBadRequest:
		if res.Outcome == Kept {
			kept := fmt.Sprintf("the report is kept and retried until the API's clock passes its window_end, for up to %.0f hours", storage.DefaultMaxAge.Hours())
			if res.ClockAhead > 0 {
				return "this node's clock is " + res.ClockAhead.String() + " ahead of Costnative's, so the API refused the report's window_end as in the future: fix the node's time sync (NTP); " + kept
			}
			return "the API refused the report's window_end as in the future, as it was built while this node's clock ran ahead; " + kept
		}
		if refusedSize(res.Refused) {
			return "the cluster has more nodes or pods than Costnative collects from one cluster (the message names the limit); upgrading the agent does not change it, contact support"
		}
		return "the API refused the report as invalid; upgrade the agent, and contact support if it persists"
	case http.StatusRequestEntityTooLarge:
		return "the report is larger than the API accepts; it is dropped, because a retry is refused the same way; contact support if it persists"
	default:
		return "retrying with backoff"
	}
}

// refusedSize reports whether the API refused the report's node or pod count (report.nodes), as
// opposed to a field of one node or pod (report.pods[3].containers).
func refusedSize(fields []string) bool {
	return refused(fields, "nodes") || refused(fields, "pods")
}

// refused reports whether any of fields ends in name, in any case: report.windowEnd or
// Report.WindowEnd for windowEnd.
func refused(fields []string, name string) bool {
	for _, f := range fields {
		if strings.EqualFold(f[strings.LastIndex(f, ".")+1:], name) {
			return true
		}
	}
	return false
}
