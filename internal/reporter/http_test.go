package reporter

import (
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"go.uber.org/zap"

	v1 "github.com/costnative/kubernetes-agent/api/v1"
	"github.com/costnative/kubernetes-agent/internal/storage"
)

func sampleReport(hour int) v1.Report {
	start := time.Now().UTC().Truncate(time.Hour).Add(time.Duration(hour-24) * time.Hour)
	return v1.Report{SchemaVersion: 1, ClusterID: "pve-dev", WindowStart: start, WindowEnd: start.Add(time.Hour), Nodes: []v1.Node{{Name: "n"}}}
}

// storedReport is the body of the API's 202, the only answer a report is deleted on.
const storedReport = `{"id":"kr_1","cluster_id":"pve-dev","status":"accepted"}`

func fixedToken(token string) TokenSource {
	return func() (string, error) { return token, nil }
}

func TestClient_SendsGzipBearerReportAndClassifiesStatus(t *testing.T) {
	const (
		final     = `{"title":"Refused","detail":"because","code":"ERR","retryable":false}`
		passing   = `{"title":"Refused","detail":"because","code":"ERR","retryable":true}`
		isFinal   = `{"title":"Refused","detail":"because","code":"ERR","isRetryable":false}`
		isPassing = `{"title":"Refused","detail":"because","code":"ERR","isRetryable":true}`
		unflagged = `{"title":"Refused","detail":"because","code":"ERR"}`
		uncoded   = `{"title":"Refused","detail":"because","retryable":false}`
		html      = `<html>Refused: because</html>`
	)
	type status struct {
		code int
		// api is the outcome under the API's own document with retryable false, other under any other body.
		api, other Outcome
	}
	statuses := []status{
		{http.StatusBadRequest, Rejected, Kept},
		{http.StatusUnauthorized, Unauthorized, Unauthorized},
		{http.StatusForbidden, Unauthorized, Unauthorized},
		{http.StatusConflict, Rejected, Kept},
		{http.StatusGone, Rejected, Kept},
		{http.StatusRequestEntityTooLarge, Rejected, Kept},
		{http.StatusUnprocessableEntity, Retry, Retry},
		{http.StatusTooManyRequests, Retry, Retry},
		{http.StatusInternalServerError, Retry, Retry},
		{http.StatusServiceUnavailable, Retry, Retry},
	}
	type testCase struct {
		name    string
		status  int
		body    string
		want    Outcome
		fromAPI bool
	}
	cases := []testCase{
		{"Accepted", http.StatusAccepted, storedReport, Accepted, false},
		{"202, HTML", http.StatusAccepted, html, Retry, false},
		{"202, empty", http.StatusAccepted, "", Retry, false},
		{"202 without an id", http.StatusAccepted, `{"cluster_id":"pve-dev","status":"Refused: because"}`, Retry, false},
		{"200 HTML", http.StatusOK, html, Retry, false},
		{"200 with the API's document", http.StatusOK, `{"id":"kr_1","cluster_id":"pve-dev","status":"Refused: because"}`, Retry, false},
		{"204", http.StatusNoContent, "", Retry, false},
	}
	for _, st := range statuses {
		name := http.StatusText(st.code)
		cases = append(cases,
			testCase{name + ", final", st.code, final, st.api, true},
			testCase{name + ", retryable", st.code, passing, st.other, true},
			testCase{name + ", final as isRetryable", st.code, isFinal, st.api, true},
			testCase{name + ", retryable as isRetryable", st.code, isPassing, st.other, true},
			testCase{name + ", without retryable", st.code, unflagged, st.other, false},
			testCase{name + ", without a code", st.code, uncoded, st.other, false},
			testCase{name + ", HTML", st.code, html, st.other, false},
			testCase{name + ", empty", st.code, "", st.other, false})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost || r.URL.Path != "/v1/kubernetes/reports" {
					t.Errorf("request = %s %s", r.Method, r.URL.Path)
				}
				if r.Header.Get("Authorization") != "Bearer cf_org_x" || r.Header.Get("Content-Encoding") != "gzip" ||
					r.Header.Get("Content-Type") != "application/json" || r.Header.Get("User-Agent") != "costnative-kubernetes-agent/0.2.0" {
					t.Errorf("headers = %v", r.Header)
				}
				zr, err := gzip.NewReader(r.Body)
				if err != nil {
					t.Fatalf("body is not gzip: %v", err)
				}
				dec := json.NewDecoder(zr)
				dec.DisallowUnknownFields()
				var got v1.Report
				if err := dec.Decode(&got); err != nil || got.ClusterID != "pve-dev" {
					t.Errorf("body = %+v %v", got, err)
				}
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			u, _ := url.Parse(srv.URL + "/")
			body, err := storage.Encode(sampleReport(10))
			if err != nil {
				t.Fatal(err)
			}
			res := NewClient(u, fixedToken("cf_org_x"), "0.2.0", nil, nil).Send(context.Background(), body)
			if res.Outcome != tc.want || res.Status != tc.status || res.FromAPI != tc.fromAPI {
				t.Fatalf("result = %+v, want outcome %v, from the API: %v", res, tc.want, tc.fromAPI)
			}
			if tc.want == Accepted && res.ID != "kr_1" {
				t.Errorf("id = %q", res.ID)
			}
			if tc.want != Accepted && tc.body != "" && !strings.Contains(res.Message, "Refused: because") {
				t.Errorf("message = %q", res.Message)
			}
		})
	}
}

// A proxy's sign-in page answers in the API's place. Followed, the redirect would turn the POST into a
// GET whose 200 says nothing about the report.
func TestClient_ARedirectIsNotFollowedAndKeepsTheReport(t *testing.T) {
	var followed atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/sign-in" {
			followed.Add(1)
			w.WriteHeader(http.StatusAccepted)
			_, _ = w.Write([]byte(storedReport))
			return
		}
		http.Redirect(w, r, "/sign-in", http.StatusFound)
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	client := NewClient(u, fixedToken("t"), "v", nil, nil)

	sent := client.Send(context.Background(), []byte("x"))
	_, me := client.Me(context.Background())

	if sent.Outcome != Retry || sent.Status != http.StatusFound || me.Outcome != Retry || me.Status != http.StatusFound {
		t.Fatalf("send = %+v, me = %+v; want both retried on the 302 itself", sent, me)
	}
	if followed.Load() != 0 {
		t.Fatalf("the redirect was followed %d times", followed.Load())
	}
}

// Usage deleted on the word of a proxy cannot be recovered, so only the API's own answer deletes it.
func TestSender_KeepsAReportSomethingElseAnsweredWithSuccess(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"200 HTML", http.StatusOK, "<html>Please sign in to the corporate proxy</html>"},
		{"202 HTML", http.StatusAccepted, "<html>queued</html>"},
		{"204", http.StatusNoContent, ""},
		{"302", http.StatusFound, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			u, _ := url.Parse(srv.URL)
			b := newBuffer(t, 1)
			s, _, logs := observedSender(t, b, NewClient(u, fixedToken("t"), "v", nil, nil))

			s.Drain(context.Background(), false)

			if length(t, b) != 1 || logs.FilterMessageSnippet("report accepted").Len() != 0 {
				t.Fatalf("buffered = %d, logs = %v; want the report kept", length(t, b), logs.All())
			}
			if logs.FilterMessageSnippet("the answer is not Costnative's: a proxy or firewall").Len() != 1 {
				t.Fatalf("logs = %v, want one that names a proxy or firewall", logs.All())
			}
		})
	}
}

func TestClient_NetworkErrorIsRetried(t *testing.T) {
	u, _ := url.Parse("http://127.0.0.1:1")
	if res := NewClient(u, fixedToken("t"), "v", nil, nil).Send(context.Background(), []byte("x")); res.Outcome != Retry {
		t.Fatalf("result = %+v", res)
	}
}

type scripted struct {
	results []Result
	calls   int
}

func (s *scripted) Send(context.Context, []byte) Result {
	r := s.results[min(s.calls, len(s.results)-1)]
	s.calls++
	return r
}

func newBuffer(t *testing.T, hours ...int) *storage.Buffer {
	t.Helper()
	b, err := storage.Open(t.TempDir(), zap.NewNop())
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hours {
		if err := b.Put(sampleReport(h)); err != nil {
			t.Fatal(err)
		}
	}
	if got := length(t, b); got != len(hours) {
		t.Fatalf("buffered %d of %d test reports", got, len(hours))
	}
	return b
}

func length(t *testing.T, b *storage.Buffer) int {
	n, err := b.Len()
	if err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSender_DrainsAcceptedAndDropsRejected(t *testing.T) {
	b := newBuffer(t, 1, 2, 3)
	client := &scripted{results: []Result{{Outcome: Accepted}, {Outcome: Rejected, Status: 409}, {Outcome: Accepted}}}
	NewSender(b, client, zap.NewNop()).Drain(context.Background(), false)
	if client.calls != 3 || length(t, b) != 0 {
		t.Fatalf("calls = %d, buffered = %d", client.calls, length(t, b))
	}
}

func TestSender_UnauthorizedKeepsReportsAndSendsThemOnceTheTokenIsAccepted(t *testing.T) {
	b := newBuffer(t, 1, 2)
	client := &scripted{results: []Result{{Outcome: Unauthorized, Status: 401}, {Outcome: Accepted}}}
	s, c, _ := observedSender(t, b, client)
	s.Drain(context.Background(), false)
	c.Advance(minBackoff - time.Nanosecond)
	s.Drain(context.Background(), false)
	if client.calls != 1 || length(t, b) != 2 {
		t.Fatalf("calls = %d, buffered = %d; a 401 must drop nothing and wait for the backoff", client.calls, length(t, b))
	}
	c.Advance(time.Nanosecond)
	s.Drain(context.Background(), false)
	if client.calls != 3 || length(t, b) != 0 || s.backoff != 0 {
		t.Fatalf("calls = %d, buffered = %d, backoff = %s; want both reports sent after the backoff", client.calls, length(t, b), s.backoff)
	}
}

func TestSender_RetryBacksOffUntilForced(t *testing.T) {
	b := newBuffer(t, 1)
	client := &scripted{results: []Result{{Outcome: Retry, Status: 503}, {Outcome: Accepted}}}
	s, c, _ := observedSender(t, b, client)
	s.Drain(context.Background(), false)
	s.Drain(context.Background(), false)
	if client.calls != 1 || length(t, b) != 1 {
		t.Fatalf("calls = %d; the second drain must wait for the backoff", client.calls)
	}
	c.Advance(minBackoff)
	s.Drain(context.Background(), false)
	if client.calls != 2 || length(t, b) != 0 {
		t.Fatalf("calls = %d, buffered = %d after the backoff", client.calls, length(t, b))
	}
}

func TestClient_ReadsRetryAfterAsSecondsOrADate(t *testing.T) {
	now := time.Date(2026, 9, 23, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		status int
		header string
		want   time.Duration
	}{
		{"seconds on 429", http.StatusTooManyRequests, "120", 2 * time.Minute},
		{"a date on 429", http.StatusTooManyRequests, now.Add(90 * time.Second).Format(http.TimeFormat), 90 * time.Second},
		{"seconds on 503", http.StatusServiceUnavailable, "7", 7 * time.Second},
		{"a date in the past", http.StatusTooManyRequests, now.Add(-time.Minute).Format(http.TimeFormat), 0},
		{"negative seconds", http.StatusTooManyRequests, "-5", 0},
		{"unreadable", http.StatusTooManyRequests, "soon", 0},
		{"absent", http.StatusTooManyRequests, "", 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.header != "" {
					w.Header().Set("Retry-After", tc.header)
				}
				w.WriteHeader(tc.status)
			}))
			defer srv.Close()
			u, _ := url.Parse(srv.URL)
			c := NewClient(u, fixedToken("t"), "v", nil, nil)
			c.now = func() time.Time { return now }
			res := c.Send(context.Background(), []byte("x"))
			if res.Outcome != Retry || res.RetryAfter != tc.want {
				t.Fatalf("result = %+v, want Retry after %s", res, tc.want)
			}
		})
	}
}

// A report the API refuses for good is dropped; one a proxy refuses is usage nobody can recover, so it
// stays. Neither holds up the reports after it.
func TestSender_ARefusedReportDoesNotBlockLaterOnes(t *testing.T) {
	const apis = `{"title":"Refused","code":"ERR","retryable":false}`
	for _, tc := range []struct {
		name   string
		status int
		body   string
		kept   int
	}{
		{"the API's 413", http.StatusRequestEntityTooLarge, apis, 0},
		{"the API's 400", http.StatusBadRequest, apis, 0},
		{"a proxy's bare 413", http.StatusRequestEntityTooLarge, "", 1},
		{"a proxy's bare 400", http.StatusBadRequest, "<html>Bad Request</html>", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) == 1 {
					w.WriteHeader(tc.status)
					_, _ = w.Write([]byte(tc.body))
					return
				}
				w.WriteHeader(http.StatusAccepted)
				_, _ = w.Write([]byte(storedReport))
			}))
			defer srv.Close()
			u, _ := url.Parse(srv.URL)
			b := newBuffer(t, 1, 2, 3)
			refused, _, err := b.Oldest()
			if err != nil {
				t.Fatal(err)
			}
			s, c, _ := observedSender(t, b, NewClient(u, fixedToken("t"), "v", nil, nil))

			s.Drain(context.Background(), false)

			if calls.Load() != 3 || length(t, b) != tc.kept {
				t.Fatalf("calls = %d, buffered = %d, want every report tried and %d kept", calls.Load(), length(t, b), tc.kept)
			}
			if tc.kept == 0 {
				return
			}
			if left, _, _ := b.Oldest(); left.Name != refused.Name {
				t.Fatalf("kept %s, want the refused %s", left.Name, refused.Name)
			}
			c.Advance(minBackoff - time.Nanosecond)
			s.Drain(context.Background(), false)
			if calls.Load() != 3 {
				t.Fatal("the kept report was sent again before the backoff")
			}
			c.Advance(time.Nanosecond)
			s.Drain(context.Background(), false)
			if calls.Load() != 4 || length(t, b) != 0 {
				t.Fatalf("calls = %d, buffered = %d; the kept report must be sent after the backoff", calls.Load(), length(t, b))
			}
		})
	}
}

func TestSender_AKeptReportWaitsAsLongAsItWasAsked(t *testing.T) {
	b := newBuffer(t, 1, 2)
	client := &scripted{results: []Result{{Outcome: Kept, Status: 409, RetryAfter: 5 * time.Minute}, {Outcome: Accepted}}}
	s, c, _ := observedSender(t, b, client)
	s.Drain(context.Background(), false)
	c.Advance(5*time.Minute - time.Nanosecond)
	s.Drain(context.Background(), false)
	if client.calls != 2 {
		t.Fatalf("calls = %d; sent again before the Retry-After", client.calls)
	}
	c.Advance(time.Nanosecond)
	s.Drain(context.Background(), false)
	if client.calls != 3 || length(t, b) != 0 {
		t.Fatalf("calls = %d, buffered = %d after the Retry-After", client.calls, length(t, b))
	}
}

func TestSender_AKeptReportThenAFailureBacksOffOnce(t *testing.T) {
	b := newBuffer(t, 1, 2, 3)
	client := &scripted{results: []Result{{Outcome: Kept, Status: 400}, {Outcome: Retry, Status: 503}}}
	s, _, _ := observedSender(t, b, client)
	s.Drain(context.Background(), false)
	if client.calls != 2 || s.backoff != minBackoff || length(t, b) != 3 {
		t.Fatalf("calls = %d, backoff = %s, buffered = %d; want the drain stopped at the failure and one backoff", client.calls, s.backoff, length(t, b))
	}
}

func TestClient_ReadsTheTokenBeforeEachRequest(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = append(seen, r.Header.Get("Authorization"))
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte(storedReport))
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	token, unreadable := "old", error(nil)
	c := NewClient(u, func() (string, error) { return token, unreadable }, "v", nil, nil)

	c.Send(context.Background(), []byte("x"))
	token = "new"
	c.Send(context.Background(), []byte("x"))
	unreadable = errors.New("no such file")
	sent := c.Send(context.Background(), []byte("x"))
	_, me := c.Me(context.Background())

	if !slices.Equal(seen, []string{"Bearer old", "Bearer new"}) {
		t.Fatalf("tokens sent = %v", seen)
	}
	if sent.Outcome != Retry || me.Outcome != Retry || !strings.Contains(sent.Message, "no such file") {
		t.Fatalf("send = %+v, me = %+v; an unreadable token is retried", sent, me)
	}
}

func TestClient_ReadsTheAPIsTimeAndHowFarTheClockIsAheadFromDate(t *testing.T) {
	serverNow := time.Date(2026, 10, 14, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name   string
		node   time.Time
		noDate bool
		ahead  time.Duration
	}{
		{"clock 7 minutes ahead", serverNow.Add(7 * time.Minute), false, 7 * time.Minute},
		{"clocks agree", serverNow, false, 0},
		{"clock behind", serverNow.Add(-10 * time.Minute), false, 0},
		{"no Date", serverNow.Add(7 * time.Minute), true, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if tc.noDate {
					w.Header()["Date"] = nil
				} else {
					w.Header().Set("Date", serverNow.Format(http.TimeFormat))
				}
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"status":400,"code":"VALIDATION_FAILED","retryable":false,"errors":[{"field":"report.windowEnd","reason":"window_end is in the future."}]}`))
			}))
			defer srv.Close()
			u, _ := url.Parse(srv.URL)
			c := NewClient(u, fixedToken("t"), "v", nil, nil)
			c.now = func() time.Time { return tc.node }

			res := c.Send(context.Background(), []byte("x"))

			wantTime := serverNow
			if tc.noDate {
				wantTime = time.Time{}
			}
			if res.Outcome != Rejected || !res.ServerTime.Equal(wantTime) || res.ClockAhead != tc.ahead {
				t.Fatalf("result = %+v, want Rejected (the sender decides on a retry) at %s, %s ahead", res, wantTime, tc.ahead)
			}
		})
	}
}

func TestSender_KeepsAReportRefusedAsEndingInTheFutureUntilTheAPIsClockPassesItsEnd(t *testing.T) {
	end := sampleReport(1).WindowEnd
	cases := []struct {
		name   string
		field  string
		date   time.Time // the response's Date; zero sends none
		node   time.Time // this node's clock
		kept   bool
		advice string
	}{
		{"clock 7 minutes ahead", "report.windowEnd", end.Add(-time.Hour), end.Add(-time.Hour + 7*time.Minute), true, "clock is 7m0s ahead"},
		{"clock 7 minutes ahead, Pascal-cased", "Report.WindowEnd", end.Add(-time.Hour), end.Add(-time.Hour + 7*time.Minute), true, "clock is 7m0s ahead"},
		{"clock fixed since the window was built", "report.windowEnd", end.Add(-time.Hour), end.Add(-time.Hour), true, "kept and retried"},
		{"clock stepped behind since", "report.windowEnd", end.Add(-time.Hour), end.Add(-time.Hour - 10*time.Minute), true, "kept and retried"},
		{"window ends at the API's time, clock 3 minutes ahead", "report.windowEnd", end, end.Add(3 * time.Minute), false, "upgrade the agent"},
		{"window ended before the API's time", "report.windowEnd", end.Add(time.Minute), end.Add(time.Minute), false, "upgrade the agent"},
		{"another field refused", "report.nodes", end.Add(-time.Hour), end.Add(-time.Hour + 7*time.Minute), false, "more nodes or pods"},
		{"no Date to compare the window with", "report.windowEnd", time.Time{}, end.Add(-time.Hour + 7*time.Minute), false, "upgrade the agent"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if calls.Add(1) > 1 {
					w.WriteHeader(http.StatusAccepted)
					_, _ = w.Write([]byte(storedReport))
					return
				}
				if tc.date.IsZero() {
					w.Header()["Date"] = nil
				} else {
					w.Header().Set("Date", tc.date.Format(http.TimeFormat))
				}
				w.WriteHeader(http.StatusBadRequest)
				_, _ = w.Write([]byte(`{"status":400,"code":"VALIDATION_FAILED","retryable":false,"errors":[{"field":"` + tc.field + `","reason":"refused"}]}`))
			}))
			defer srv.Close()
			u, _ := url.Parse(srv.URL)
			client := NewClient(u, fixedToken("t"), "v", nil, nil)
			client.now = func() time.Time { return tc.node }
			b := newBuffer(t, 1)
			s, c, logs := observedSender(t, b, client)

			s.Drain(context.Background(), false)

			if got := length(t, b); calls.Load() != 1 || got != map[bool]int{true: 1, false: 0}[tc.kept] {
				t.Fatalf("calls = %d, buffered = %d, want the report kept: %v", calls.Load(), got, tc.kept)
			}
			if logs.FilterMessageSnippet(tc.advice).Len() != 1 {
				t.Fatalf("logs = %v, want one naming %q", logs.All(), tc.advice)
			}
			if !tc.kept {
				return
			}
			if logs.FilterMessageSnippet("report not sent").Len() != 1 || logs.FilterMessageSnippet("dropped").Len() != 0 {
				t.Fatalf("logs = %v; want one retry and no drop", logs.All())
			}
			c.Advance(minBackoff)
			s.Drain(context.Background(), false)
			if calls.Load() != 2 || length(t, b) != 0 {
				t.Fatalf("calls = %d, buffered = %d; the kept report must be sent after the backoff", calls.Load(), length(t, b))
			}
		})
	}
}

// A cluster token never expires, so one that worked until now is refused with 401 because it was
// revoked or its creator's account was disabled or deleted; the advice says so and how to replace it.
func TestAdvice_UnauthorizedSaysWhyATokenStopsAndHowToReplaceIt(t *testing.T) {
	got := Advice(Result{Outcome: Unauthorized, Status: http.StatusUnauthorized, FromAPI: true})
	for _, want := range []string{"revoked", "disabled or deleted", "New token on the cluster", "revoke the old one"} {
		if !strings.Contains(got, want) {
			t.Errorf("Advice(401) = %q, want it to contain %q", got, want)
		}
	}
}

// The API answers 409 both for another agent reporting the cluster, which repeats for the report, and
// for a write that lost its concurrency retries, which says retryable: only the first drops the report.
func TestClient_KeepsAReportRefusedWithARetryableConflict(t *testing.T) {
	cases := []struct {
		name    string
		body    string
		want    Outcome
		blamed  bool
		advised string
	}{
		{"concurrency conflict", `{"title":"Conflict","status":409,"code":"concurrency_conflict","retryable":true}`, Kept, false, "retrying with backoff"},
		{"another agent", `{"title":"Conflict","status":409,"code":"conflict","retryable":false}`, Rejected, true, "run one agent per cluster"},
		{"no problem body", ``, Kept, false, "a proxy or firewall"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/problem+json")
				w.WriteHeader(http.StatusConflict)
				_, _ = w.Write([]byte(tc.body))
			}))
			defer srv.Close()
			u, _ := url.Parse(srv.URL)
			body, err := storage.Encode(sampleReport(10))
			if err != nil {
				t.Fatal(err)
			}
			res := NewClient(u, fixedToken("cf_org_x"), "0.2.0", nil, nil).Send(context.Background(), body)
			if res.Outcome != tc.want || res.Status != http.StatusConflict {
				t.Fatalf("result = %+v, want outcome %v", res, tc.want)
			}
			advice := Advice(res)
			if !strings.Contains(advice, tc.advised) {
				t.Fatalf("Advice = %q, want it to contain %q", advice, tc.advised)
			}
			if got := strings.Contains(advice, "another agent"); got != tc.blamed {
				t.Fatalf("Advice = %q blames another agent: %v, want %v", advice, got, tc.blamed)
			}
		})
	}
}

func TestProblemMessage_IsCutBetweenCharacters(t *testing.T) {
	letters := strings.Repeat("a", 299)
	for name, tc := range map[string]struct{ detail, want string }{
		"a character across the limit is left out": {letters + "ü and more", letters},
		"a character that ends at it is kept":      {letters[:298] + "ü and more", letters[:298] + "ü"},
		"a message of the limit is whole":          {letters + "a", letters + "a"},
	} {
		t.Run(name, func(t *testing.T) {
			got := problemMessage(v1.Problem{Detail: tc.detail}, nil)
			if got != tc.want || !utf8.ValidString(got) {
				t.Errorf("message = %q, want %q", got, tc.want)
			}
		})
	}
}
