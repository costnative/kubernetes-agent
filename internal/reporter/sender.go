package reporter

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/costnative/kubernetes-agent/internal/metrics"
	"github.com/costnative/kubernetes-agent/internal/storage"
)

const (
	minBackoff = 30 * time.Second
	maxBackoff = 15 * time.Minute
	maxSpread  = 5 * time.Minute
)

// Sender drains the buffer oldest first, off the poll loop.
type Sender struct {
	buffer *storage.Buffer
	client interface {
		Send(ctx context.Context, gzipBody []byte) Result
	}
	logger *zap.Logger
	now    func() time.Time
	// jitter returns a random duration in [0, d).
	jitter func(d time.Duration) time.Duration
	// spread is how long after a window closes this agent waits to send it.
	spread time.Duration
	wake   chan struct{}

	mu      sync.Mutex
	backoff time.Duration
	retryAt time.Time
	// refused is whether the backoff follows a refused token rather than an API that asked to wait.
	refused bool

	accepted atomic.Bool
}

// NewSender drains buffer through client.
func NewSender(buffer *storage.Buffer, client interface {
	Send(ctx context.Context, gzipBody []byte) Result
}, logger *zap.Logger) *Sender {
	s := &Sender{buffer: buffer, client: client, logger: logger.Named("sender"), now: time.Now, jitter: randomBelow, wake: make(chan struct{}, 1)}
	s.spread = s.jitter(maxSpread)
	return s
}

// randomBelow is a uniformly random duration in [0, d), or 0 when d is not positive.
func randomBelow(d time.Duration) time.Duration {
	if d <= 0 {
		return 0
	}
	return rand.N(d) //nolint:gosec // send jitter needs no unpredictability
}

// Wake asks the sender to drain now. It never blocks.
func (s *Sender) Wake() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// TokenAccepted ends the backoff a refused token left, because the token file now holds one the API
// accepts. A backoff the API or the network caused stays. It never waits for a drain under way: the
// next drain reads it.
func (s *Sender) TokenAccepted() { s.accepted.Store(true) }

// Run drains on every wake until ctx ends.
func (s *Sender) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-s.wake:
			s.Drain(ctx, false)
		}
	}
}

// Drain sends buffered reports, oldest first, until none is left or an attempt fails for a reason
// every report shares. A report refused alone is passed over, so it never holds up the later ones,
// and is sent again after the backoff. A whole clock hour, the window every agent closes at once, is
// held until this agent's spread after it, so agents do not all post at once. A window a start or a
// stop cut short is not, even when the hour ends it, so a new install still reports within minutes
// however close to the hour it starts. force ignores the backoff and the spread, for the shutdown
// flush.
func (s *Sender) Drain(ctx context.Context, force bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.accepted.Swap(false) && s.refused {
		s.backoff, s.retryAt, s.refused = 0, time.Time{}, false
	}
	now := s.now()
	if !force && now.Before(s.retryAt) {
		return
	}
	last, kept, keptFor := "", false, time.Duration(0)
	defer func() {
		if kept && ctx.Err() == nil {
			s.postpone(keptFor)
		}
	}()
	for ctx.Err() == nil {
		entry, ok, err := s.buffer.Next(last)
		if err != nil {
			s.logger.Error("reading the buffer failed", zap.Error(err))
			return
		}
		if !ok {
			return
		}
		if !force && wholeClockHour(entry) && now.Before(entry.WindowEnd.Add(s.spread)) {
			return
		}
		metrics.ReportBytes.Observe(float64(len(entry.Body)))
		res := s.client.Send(ctx, entry.Body)
		if res.Outcome == Rejected && res.refusedAsFuture(entry.WindowEnd) {
			res.Outcome = Kept
		}
		fields := []zap.Field{zap.String("report", entry.Name), zap.Int("status", res.Status), zap.String("message", res.Message)}

		switch res.Outcome {
		case Accepted:
			metrics.Reports.WithLabelValues("accepted").Inc()
			if !kept {
				s.backoff, s.retryAt = 0, time.Time{}
			}
			s.logger.Info("report accepted", zap.String("report", entry.Name), zap.String("id", res.ID))
			if err := s.buffer.Remove(entry.Name); err != nil {
				s.logger.Error("removing a sent report failed", zap.Error(err))
				return
			}
		case Rejected:
			metrics.Reports.WithLabelValues("rejected").Inc()
			metrics.BufferDropped.WithLabelValues("rejected").Inc()
			s.logger.Error("report refused and dropped: "+Advice(res), fields...)
			if err := s.buffer.Remove(entry.Name); err != nil {
				s.logger.Error("removing a refused report failed", zap.Error(err))
				return
			}
		case Kept:
			metrics.Reports.WithLabelValues("retry").Inc()
			last, kept, keptFor = entry.Name, true, max(keptFor, res.RetryAfter)
			s.logger.Warn("report not sent: "+Advice(res), fields...)
		case Unauthorized:
			metrics.Reports.WithLabelValues("unauthorized").Inc()
			kept = false
			s.logger.Error("report refused: "+Advice(res), append(fields, zap.Duration("retry_in", s.postpone(max(keptFor, res.RetryAfter))))...)
			s.refused = true
			return
		default:
			metrics.Reports.WithLabelValues("retry").Inc()
			if ctx.Err() != nil {
				return
			}
			kept = false
			s.logger.Warn("report not sent: "+Advice(res), append(fields, zap.Duration("retry_in", s.postpone(max(keptFor, res.RetryAfter))))...)
			return
		}
	}
}

// postpone holds the next drain for a jittered, doubling backoff, at least as long as the API asked,
// and returns how long that is.
func (s *Sender) postpone(asked time.Duration) time.Duration {
	next, wait := nextWait(s.backoff, asked, s.jitter)
	s.backoff, s.retryAt, s.refused = next, s.now().Add(wait), false
	return wait
}

// NextWait is the backoff after one of backoff, zero for the first, and how long to hold the next
// request to the API: a random part of it, at least as long as the API asked.
func NextWait(backoff, asked time.Duration) (next, wait time.Duration) {
	return nextWait(backoff, asked, randomBelow)
}

func nextWait(backoff, asked time.Duration, jitter func(time.Duration) time.Duration) (next, wait time.Duration) {
	next = min(max(2*backoff, minBackoff), maxBackoff)
	return next, min(max(jitter(next), asked), maxBackoff)
}

func wholeClockHour(e storage.Entry) bool {
	return e.WindowStart.Equal(e.WindowStart.Truncate(time.Hour)) && e.WindowEnd.Equal(e.WindowStart.Add(time.Hour))
}
