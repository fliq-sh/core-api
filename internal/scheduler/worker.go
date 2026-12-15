package scheduler

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/rand"
	"os"
	"time"

	"github.com/ErlanBelekov/dist-job-scheduler/internal/domain"
	"github.com/ErlanBelekov/dist-job-scheduler/internal/metrics"
	"github.com/ErlanBelekov/dist-job-scheduler/internal/repository"
)

type Worker struct {
	id                 string
	repo               repository.JobRepository
	attempts           repository.AttemptRepository
	credits            repository.CreditRepository
	signingSecrets     repository.SigningSecretRepository
	executor           *Executor
	alerts             *AlertNotifier
	lowBalance         LowBalanceConfig
	logger             *slog.Logger
	pollInterval       time.Duration
	concurrency        int
	webhookMaxAttempts int
	sem                chan struct{}
}

func NewWorker(
	repo repository.JobRepository,
	attempts repository.AttemptRepository,
	credits repository.CreditRepository,
	alerts *AlertNotifier,
	lowBalance LowBalanceConfig,
	logger *slog.Logger,
	pollInterval time.Duration,
	concurrency int,
	webhookMaxAttempts int,
	signingSecrets repository.SigningSecretRepository,
) *Worker {
	hostname, _ := os.Hostname()
	id := fmt.Sprintf("%s-%d", hostname, os.Getpid())
	return &Worker{
		id:                 id,
		repo:               repo,
		attempts:           attempts,
		credits:            credits,
		signingSecrets:     signingSecrets,
		executor:           NewExecutor(logger),
		alerts:             alerts,
		lowBalance:         lowBalance,
		logger:             logger.With("worker_id", id),
		pollInterval:       pollInterval,
		concurrency:        concurrency,
		webhookMaxAttempts: webhookMaxAttempts,
		sem:                make(chan struct{}, concurrency),
	}
}

// alertJobFailure fires a best-effort failure alert for a permanently-failed job.
func (w *Worker) alertJobFailure(ctx context.Context, job *domain.Job, statusCode *int, errMsg string) {
	w.alerts.NotifyFailureAsync(ctx, domain.AlertEvent{
		UserID:       job.UserID,
		ResourceType: domain.AlertResourceJob,
		ResourceID:   job.ID,
		URL:          job.URL,
		Method:       job.Method,
		LastError:    errMsg,
		StatusCode:   statusCode,
		Attempts:     job.RetryCount + 1,
		FailedAt:     time.Now(),
	})
}

// buildDelivery constructs the durable webhook delivery for a terminal job state,
// or returns nil when the job has no webhook_url. The row is written in the same
// transaction as the job's terminal transition (CompleteWithWebhook /
// FailWithWebhook), so a crash can't leave a terminal job without its delivery.
// The actual HTTP POST + retries happen off this path, in WebhookDispatcher, so a
// slow customer URL never stalls job execution. Call with job.Status already set
// to the terminal state so the payload reflects it.
func (w *Worker) buildDelivery(ctx context.Context, job *domain.Job, event domain.WebhookEvent, statusCode *int) *domain.WebhookDelivery {
	if job.WebhookURL == nil {
		return nil
	}

	completedAt := time.Now().UTC().Format(time.RFC3339)
	if job.CompletedAt != nil {
		completedAt = job.CompletedAt.UTC().Format(time.RFC3339)
	}

	body, err := json.Marshal(WebhookPayload{
		Event:       string(event),
		JobID:       job.ID,
		Status:      string(job.Status),
		StatusCode:  statusCode,
		LastError:   job.LastError,
		CompletedAt: completedAt,
		AttemptNum:  job.RetryCount + 1,
	})
	if err != nil {
		// A payload we can't marshal can't be delivered; log and skip the webhook
		// rather than blocking the job's terminal transition.
		w.logger.ErrorContext(ctx, "marshal webhook payload", "job_id", job.ID, "error", err)
		return nil
	}

	jobID := job.ID
	return &domain.WebhookDelivery{
		UserID:      job.UserID,
		JobID:       &jobID,
		Event:       event,
		URL:         *job.WebhookURL,
		Headers:     job.WebhookHeaders,
		Payload:     body,
		MaxAttempts: w.webhookMaxAttempts,
	}
}

func (w *Worker) Start(ctx context.Context) {
	metrics.WorkerStartTime.SetToCurrentTime()

	ticker := time.NewTicker(w.pollInterval)
	defer ticker.Stop()

	w.logger.InfoContext(ctx, "worker started", "concurrency", w.concurrency)

	for {
		select {
		case <-ctx.Done():
			metrics.WorkerShutdownsTotal.Inc()
			w.logger.InfoContext(ctx, "worker shut down")
			return
		case <-ticker.C:
			w.processBatch(ctx)
		}
	}
}

func (w *Worker) processBatch(ctx context.Context) {
	available := cap(w.sem) - len(w.sem)
	if available == 0 {
		return
	}

	jobs, err := w.repo.Claim(ctx, w.id, available)
	if err != nil {
		w.logger.ErrorContext(ctx, "claim jobs", "error", err)
		return
	}

	if len(jobs) == 0 {
		return
	}

	w.logger.InfoContext(ctx, "claimed jobs", "count", len(jobs), "slots_used", len(w.sem)+len(jobs), "slots_total", cap(w.sem))

	for _, job := range jobs {
		w.sem <- struct{}{}
		go func(j *domain.Job) {
			metrics.JobsInFlight.Inc()
			defer metrics.JobsInFlight.Dec()
			defer func() { <-w.sem }()
			w.runJob(ctx, j)
		}(job)
	}
}

func (w *Worker) runJob(ctx context.Context, job *domain.Job) {
	metrics.JobPickupLatency.Observe(time.Since(job.CreatedAt).Seconds())

	startedAt := time.Now()

	// Open the attempt record before executing so a worker crash leaves a
	// visible incomplete entry (completed_at = NULL) in the history.
	attempt, err := w.attempts.CreateAttempt(ctx, &domain.JobAttempt{
		JobID:      job.ID,
		AttemptNum: job.RetryCount + 1,
		WorkerID:   w.id,
		StartedAt:  startedAt,
	})
	if err != nil {
		// Fatal: if the DB is unhealthy enough to reject this write, all subsequent
		// writes (Complete/Reschedule/Fail) will fail too. Return now — the job
		// stays in "running" status, the heartbeat stops, and the reaper will
		// reschedule it to "pending" after the stale cutoff.
		w.logger.ErrorContext(ctx, "create attempt record, aborting run — reaper will reschedule", "job_id", job.ID, "error", err)
		return
	}

	// Gate 2: check credits before executing (catches retries for users who ran out).
	// Fail immediately rather than executing and wasting a remote call.
	ok, err := w.credits.HasCredits(ctx, job.UserID)
	if err != nil {
		w.logger.WarnContext(ctx, "credit check failed, proceeding anyway", "job_id", job.ID, "error", err)
	} else if !ok {
		errMsg := "insufficient credits"
		w.closeAttempt(ctx, attempt, nil, &errMsg, time.Since(startedAt).Milliseconds())
		job.Status = domain.StatusFailed
		job.LastError = &errMsg
		if failErr := w.repo.FailWithWebhook(ctx, job.ID, errMsg, w.buildDelivery(ctx, job, domain.WebhookEventJobFailed, nil)); failErr != nil {
			w.logger.ErrorContext(ctx, "mark job failed (no credits)", "job_id", job.ID, "error", failErr)
		}
		w.alertJobFailure(ctx, job, nil, errMsg)
		w.logger.WarnContext(ctx, "job permanently failed: insufficient credits", "job_id", job.ID)
		return
	}

	// execCtx is the context the HTTP call runs under. The heartbeat goroutine
	// fences it (cancels with errLeaseLost) if we can no longer prove we still
	// hold this job — see heartbeat().
	execCtx, cancelExec := context.WithCancelCause(ctx)
	defer cancelExec(nil)
	heartbeatCtx, cancelHeartbeat := context.WithCancel(ctx)
	defer cancelHeartbeat()
	go w.heartbeat(heartbeatCtx, job.ID, func() { cancelExec(errLeaseLost) })

	var signingSecret string
	secret, err := w.signingSecrets.GetActive(ctx, job.UserID)
	if err != nil && !errors.Is(err, domain.ErrSigningSecretNotFound) {
		w.logger.WarnContext(ctx, "fetch signing secret failed, proceeding unsigned",
			"job_id", job.ID, "user_id", job.UserID, "error", err)
	} else if err == nil {
		signingSecret = secret.Secret
	}

	w.logger.InfoContext(ctx, "executing job", "job_id", job.ID, "method", job.Method, "url", job.URL)

	result := w.executor.Run(execCtx, job, signingSecret)
	durationMS := time.Since(startedAt).Milliseconds()

	// If we lost our heartbeat lease mid-flight, the reaper now owns this job and
	// may already have handed it to another worker. Relinquish silently: writing
	// any outcome here would race the reaper and could double-increment
	// retry_count or stomp another worker's result. The open attempt row stays
	// completed_at=NULL — identical to a crash, and the reaper recovers the job.
	if errors.Is(context.Cause(execCtx), errLeaseLost) {
		w.logger.ErrorContext(ctx, "relinquished job after lease loss; reaper will recover", "job_id", job.ID)
		return
	}

	// Deduct 1 credit for this execution attempt, regardless of outcome.
	// Placed here (after HTTP call, before outcome branch) so we always charge
	// for work done. A crash between Run() and here means the job is re-attempted
	// by the reaper; the user gets one free attempt in that rare case — acceptable.
	crossing, deductErr := w.credits.Deduct(ctx, job.UserID, job.ID, w.lowBalance.Threshold)
	if deductErr != nil {
		w.logger.WarnContext(ctx, "credit deduction failed", "job_id", job.ID, "error", deductErr)
		// Non-fatal: job outcome is not affected.
	} else {
		fireCreditLow(ctx, w.alerts, w.lowBalance, job.UserID, crossing)
	}

	if isSuccessfulResult(result) {
		metrics.JobExecutionDuration.WithLabelValues("success").Observe(result.Duration.Seconds())
		metrics.JobsCompletedTotal.WithLabelValues("success").Inc()
		w.closeAttempt(ctx, attempt, &result.StatusCode, nil, durationMS)
		job.Status = domain.StatusCompleted
		if err := w.repo.CompleteWithWebhook(ctx, job.ID, w.buildDelivery(ctx, job, domain.WebhookEventJobCompleted, &result.StatusCode)); err != nil {
			w.logger.ErrorContext(ctx, "mark job complete", "job_id", job.ID, "error", err)
		}
		w.logger.InfoContext(ctx, "job completed", "job_id", job.ID, "duration", result.Duration)
		return
	}

	errMsg := ""
	if result.Err != nil {
		errMsg = result.Err.Error()
	} else {
		errMsg = fmt.Sprintf("unexpected status code: %d", result.StatusCode)
	}

	var statusCode *int
	if result.StatusCode != 0 {
		statusCode = &result.StatusCode
	}
	metrics.JobExecutionDuration.WithLabelValues("failure").Observe(result.Duration.Seconds())
	w.closeAttempt(ctx, attempt, statusCode, &errMsg, durationMS)

	if job.RetryCount < job.MaxRetries {
		retryAt := time.Now().Add(retryDelay(job.Backoff, job.RetryCount))
		if err := w.repo.Reschedule(ctx, job.ID, errMsg, retryAt); err != nil {
			w.logger.ErrorContext(ctx, "reschedule job", "job_id", job.ID, "error", err)
		}
		metrics.JobsCompletedTotal.WithLabelValues("retry").Inc()
		w.logger.WarnContext(ctx, "job failed, will retry",
			"job_id", job.ID,
			"error", errMsg,
			"attempt", job.RetryCount+1,
			"max_retries", job.MaxRetries,
			"retry_at", retryAt,
		)
	} else {
		job.Status = domain.StatusFailed
		job.LastError = &errMsg
		if err := w.repo.FailWithWebhook(ctx, job.ID, errMsg, w.buildDelivery(ctx, job, domain.WebhookEventJobFailed, statusCode)); err != nil {
			w.logger.ErrorContext(ctx, "mark job failed", "job_id", job.ID, "error", err)
		}
		w.alertJobFailure(ctx, job, statusCode, errMsg)
		metrics.JobsCompletedTotal.WithLabelValues("failed").Inc()
		w.logger.WarnContext(ctx, "job permanently failed", "job_id", job.ID, "error", errMsg)
	}
}

// closeAttempt writes the execution outcome to the attempt record.
func (w *Worker) closeAttempt(ctx context.Context, attempt *domain.JobAttempt, statusCode *int, errMsg *string, durationMS int64) {
	if err := w.attempts.CompleteAttempt(ctx, attempt.ID, attempt.StartedAt, statusCode, errMsg, durationMS); err != nil {
		w.logger.ErrorContext(ctx, "complete attempt record", "job_id", attempt.JobID, "error", err)
	}
}

const (
	heartbeatInterval = 10 * time.Second
	// heartbeatLeaseTimeout is how long we keep executing without a successful
	// heartbeat before fencing ourselves off. It must be < the reaper's stale
	// cutoff (30s, see cmd/scheduler/main.go) so the current owner relinquishes
	// the job BEFORE the reaper hands it to another worker — otherwise the target
	// endpoint can get two concurrent deliveries. It also rides out brief blips
	// (e.g. a Postgres failover, normally a few seconds) without aborting.
	heartbeatLeaseTimeout = 20 * time.Second
)

// errLeaseLost is the cancellation cause when a worker fences its own in-flight
// execution after failing to refresh the heartbeat lease.
var errLeaseLost = errors.New("heartbeat lease lost")

// heartbeat keeps heartbeat_at fresh so the reaper doesn't reschedule a job
// we're still running. If it can't update for heartbeatLeaseTimeout, it calls
// onLeaseLost to fence the in-flight execution and stops.
func (w *Worker) heartbeat(ctx context.Context, jobID string, onLeaseLost func()) {
	ticker := time.NewTicker(heartbeatInterval)
	defer ticker.Stop()
	lastSuccess := time.Now()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.repo.UpdateHeartbeat(ctx, jobID); err != nil {
				staleFor := time.Since(lastSuccess)
				w.logger.WarnContext(ctx, "heartbeat failed", "job_id", jobID, "stale_for", staleFor, "error", err)
				if staleFor >= heartbeatLeaseTimeout {
					w.logger.ErrorContext(ctx, "heartbeat lease lost, fencing in-flight execution to avoid duplicate delivery",
						"job_id", jobID, "stale_for", staleFor)
					metrics.LeaseLostTotal.Inc()
					onLeaseLost()
					return
				}
			} else {
				lastSuccess = time.Now()
			}
		}
	}
}

func retryDelay(backoff domain.Backoff, retryCount int) time.Duration {
	base := 30 * time.Second
	switch backoff {
	case domain.BackoffExponential:
		delay := time.Duration(float64(base) * math.Pow(2, float64(retryCount)))
		delay = min(delay, time.Hour)
		jitter := time.Duration(rand.Int63n(int64(delay/2))) - delay/4
		return delay + jitter
	case domain.BackoffLinear:
		return base * time.Duration(retryCount+1)
	default:
		return base
	}
}
