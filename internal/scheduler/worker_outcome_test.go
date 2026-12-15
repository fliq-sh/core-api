package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ErlanBelekov/dist-job-scheduler/internal/domain"
	"github.com/ErlanBelekov/dist-job-scheduler/internal/repository"
	"github.com/ErlanBelekov/dist-job-scheduler/internal/testutil"
)

type outcomeCounts struct {
	completed, rescheduled, failed atomic.Int32
	deducted                       atomic.Int32
	attemptStatus                  atomic.Int32
	attemptHadErr                  atomic.Bool
}

// newOutcomeWorker wires a Worker whose executor can reach loopback httptest
// servers and whose repositories record which terminal path runJob took.
func newOutcomeWorker(t *testing.T, c *outcomeCounts) *Worker {
	t.Helper()
	repo := &testutil.MockJobRepository{
		CompleteWithWebhookFn: func(context.Context, string, *domain.WebhookDelivery) error {
			c.completed.Add(1)
			return nil
		},
		RescheduleFn: func(context.Context, string, string, time.Time) error {
			c.rescheduled.Add(1)
			return nil
		},
		FailWithWebhookFn: func(context.Context, string, string, *domain.WebhookDelivery) error {
			c.failed.Add(1)
			return nil
		},
	}
	attempts := &testutil.MockAttemptRepository{
		CreateAttemptFn: func(_ context.Context, a *domain.JobAttempt) (*domain.JobAttempt, error) {
			a.ID = "attempt-1"
			return a, nil
		},
		CompleteAttemptFn: func(_ context.Context, _ string, _ time.Time, statusCode *int, errMsg *string, _ int64) error {
			if statusCode != nil {
				c.attemptStatus.Store(int32(*statusCode))
			}
			c.attemptHadErr.Store(errMsg != nil)
			return nil
		},
	}
	credits := &testutil.MockCreditRepository{
		HasCreditsFn: func(context.Context, string) (bool, error) { return true, nil },
		DeductFn: func(context.Context, string, string, int64) (*repository.LowBalanceCrossing, error) {
			c.deducted.Add(1)
			return nil, nil
		},
	}
	alerts := newAlertNotifier(slog.Default(), &testutil.MockAlertChannelRepository{}, nil, http.DefaultClient)
	w := NewWorker(repo, attempts, credits, alerts, LowBalanceConfig{}, slog.Default(),
		time.Second, 1, 10, &testutil.MockSigningSecretRepository{})
	w.executor = NewExecutorWithTransport(slog.Default(), http.DefaultTransport)
	return w
}

// A job is successful when the target answers with any 2xx. Webhook-style
// endpoints (GitHub workflow dispatch, Slack, most "accepted" APIs) answer
// 201/202/204; treating those as failures re-fires a request that already
// succeeded and bills the user for every redundant retry.
func TestWorker_RunJob_StatusCodeOutcome(t *testing.T) {
	tests := []struct {
		code        int
		wantSuccess bool
	}{
		{http.StatusOK, true},
		{http.StatusCreated, true},
		{http.StatusAccepted, true},
		{http.StatusNonAuthoritativeInfo, true},
		{http.StatusNoContent, true},
		{http.StatusResetContent, true},
		{http.StatusPartialContent, true},
		{299, true},
		{http.StatusMultipleChoices, false},
		{http.StatusNotModified, false},
		{http.StatusBadRequest, false},
		{http.StatusNotFound, false},
		{http.StatusTooManyRequests, false},
		{http.StatusInternalServerError, false},
		{http.StatusServiceUnavailable, false},
	}
	for _, tt := range tests {
		t.Run(fmt.Sprint(tt.code), func(t *testing.T) {
			var hits atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, _ *http.Request) {
				hits.Add(1)
				rw.WriteHeader(tt.code)
			}))
			defer srv.Close()

			var c outcomeCounts
			w := newOutcomeWorker(t, &c)
			job := testutil.NewJob(testutil.WithURL(srv.URL), testutil.WithMethod("POST"))
			job.MaxRetries = 3

			w.runJob(context.Background(), job)

			if got := hits.Load(); got != 1 {
				t.Fatalf("target hit %d times, want 1", got)
			}
			if got := c.deducted.Load(); got != 1 {
				t.Errorf("credits deducted %d times, want exactly 1 per attempt", got)
			}
			if got := c.attemptStatus.Load(); got != int32(tt.code) {
				t.Errorf("attempt status_code = %d, want %d", got, tt.code)
			}
			if tt.wantSuccess {
				if c.completed.Load() != 1 || c.rescheduled.Load() != 0 || c.failed.Load() != 0 {
					t.Errorf("completed=%d rescheduled=%d failed=%d, want job completed with no retry",
						c.completed.Load(), c.rescheduled.Load(), c.failed.Load())
				}
				if c.attemptHadErr.Load() {
					t.Error("attempt recorded an error for a successful response")
				}
			} else {
				if c.completed.Load() != 0 || c.rescheduled.Load() != 1 {
					t.Errorf("completed=%d rescheduled=%d, want job rescheduled for retry",
						c.completed.Load(), c.rescheduled.Load())
				}
				if !c.attemptHadErr.Load() {
					t.Error("attempt recorded no error for a failed response")
				}
			}
		})
	}
}

func TestIsSuccessfulResult(t *testing.T) {
	tests := []struct {
		name   string
		result ExecutionResult
		want   bool
	}{
		{"199", ExecutionResult{StatusCode: 199}, false},
		{"200", ExecutionResult{StatusCode: 200}, true},
		{"204", ExecutionResult{StatusCode: 204}, true},
		{"299", ExecutionResult{StatusCode: 299}, true},
		{"300", ExecutionResult{StatusCode: 300}, false},
		{"zero", ExecutionResult{}, false},
		{"transport error with 200", ExecutionResult{StatusCode: 200, Err: fmt.Errorf("read body: EOF")}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := isSuccessfulResult(tt.result); got != tt.want {
				t.Errorf("isSuccessfulResult(%+v) = %v, want %v", tt.result, got, tt.want)
			}
		})
	}
}
