package main

import (
	"context"
	"time"

	"go.uber.org/zap"

	"github.com/costnative/kubernetes-agent/internal/reporter"
)

// clusterAnswer is what the API said about the cluster a token names.
type clusterAnswer struct {
	// token is what the token file held just before the API was asked.
	token string
	// clusterID is empty when the API did not name one; result then says what happened.
	clusterID string
	result    reporter.Result
	// err is set for a token every report would be refused with.
	err error
}

// tokenWatch asks for the agent's cluster again while the agent runs. A token names one cluster for
// good, so it asks only about a token the API has not named a cluster for yet: one that replaced the
// last in the token file, or the first one when the API could not be asked at start.
type tokenWatch struct {
	read func() (string, error)
	ask  func(context.Context) clusterAnswer
	// confirmed is the token the API named the agent's cluster for, empty while there is none.
	confirmed string
	// last is what the token file held at the last check.
	last string
	// asking is whether a question is under way; its answer arrives on answers.
	asking  bool
	answers chan clusterAnswer
	backoff time.Duration
	retryAt time.Time
}

// newTokenWatch continues from first, the answer the start got.
func newTokenWatch(read func() (string, error), ask func(context.Context) clusterAnswer, first clusterAnswer, now time.Time) *tokenWatch {
	w := &tokenWatch{read: read, ask: ask, last: first.token, answers: make(chan clusterAnswer, 1)}
	if first.clusterID != "" {
		w.confirmed = first.token
	} else {
		w.postpone(first.result, now)
	}
	return w
}

// postpone holds the next question about the same token for a backoff, and returns how long.
func (w *tokenWatch) postpone(res reporter.Result, now time.Time) time.Duration {
	next, wait := nextWait(w.backoff, res.RetryAfter)
	w.backoff, w.retryAt = next, now.Add(wait)
	return wait
}

// checkToken asks the API for the token's cluster, off the poll loop, when that is not known yet.
func (a *agent) checkToken(ctx context.Context) {
	w := a.tokens
	if w == nil || w.asking {
		return
	}
	token, err := w.read()
	if err != nil {
		// The sender reads the same file before each report and logs why it cannot.
		return
	}
	if token != w.last {
		w.last, w.backoff, w.retryAt = token, 0, time.Time{}
		if token == w.confirmed {
			a.sender.TokenAccepted()
		}
	}
	if token == w.confirmed || a.now().Before(w.retryAt) {
		return
	}
	w.asking = true
	go func() { w.answers <- w.ask(ctx) }()
}

// learned takes the answer to checkToken's question. A refusal does not stop the agent as it does at
// start: it keeps collecting, and the token that replaces the refused one is asked about at once. For
// another cluster, everything collected until now is dropped, the open window included: it names the
// previous cluster, whose token is gone, so the API would refuse it for as long as it is kept, and
// under the new name it would be reported as another cluster's usage.
func (a *agent) learned(got clusterAnswer) error {
	w := a.tokens
	w.asking = false
	defer a.sender.Wake()
	if token, err := w.read(); err != nil || token != got.token {
		// A drop cannot be undone, so it never follows from a token that is already replaced.
		return nil
	}
	if got.clusterID == "" {
		wait := zap.Duration("retry_in", w.postpone(got.result, a.now()))
		if got.err != nil {
			a.logger.Error("the API token cannot report a cluster; usage is still collected and kept", wait, zap.Error(got.err))
		} else {
			a.logger.Warn("could not read the cluster from the API token; reports are sent and retried as usual", wait,
				zap.Int("status", got.result.Status), zap.String("message", got.result.Message))
		}
		return nil
	}
	w.confirmed = got.token
	if a.aggregator.SwitchCluster(got.clusterID, a.now()) {
		a.logger.Warn("the API token names another cluster than before: usage is reported for it from now on, and the previous cluster's unsent usage is dropped",
			zap.String("cluster_id", got.clusterID))
	}
	if err := a.named(got.clusterID); err != nil {
		return err
	}
	a.sender.TokenAccepted()
	return nil
}
