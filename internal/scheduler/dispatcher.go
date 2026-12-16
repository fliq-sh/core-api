package scheduler

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/ErlanBelekov/dist-job-scheduler/internal/domain"
	"github.com/ErlanBelekov/dist-job-scheduler/internal/repository"
	"github.com/robfig/cron/v3"
)

type Dispatcher struct {
	scheduleRepo repository.ScheduleRepository
	creditRepo   repository.CreditRepository
	logger       *slog.Logger
	interval     time.Duration
}

func NewDispatcher(repo repository.ScheduleRepository, credits repository.CreditRepository, logger *slog.Logger, interval time.Duration) *Dispatcher {
	return &Dispatcher{
		scheduleRepo: repo,
		creditRepo:   credits,
		logger:       logger.With("component", "dispatcher"),
		interval:     interval,
	}
}

func (d *Dispatcher) Start(ctx context.Context) {
	ticker := time.NewTicker(d.interval)
	defer ticker.Stop()

	d.logger.Info("dispatcher started", "interval", d.interval)

	for {
		select {
		case <-ctx.Done():
			d.logger.Info("dispatcher shut down")
			return
		case <-ticker.C:
			d.dispatch(ctx)
		}
	}
}

func (d *Dispatcher) dispatch(ctx context.Context) {
	creditFilter := func(filterCtx context.Context, userID string) bool {
		ok, err := d.creditRepo.HasCredits(filterCtx, userID)
		if err != nil {
			d.logger.WarnContext(filterCtx, "credit check error in dispatcher, allowing job", "user_id", userID, "error", err)
			return true // fail open: prefer firing over silently dropping
		}
		return ok
	}

	jobs, err := d.scheduleRepo.ClaimAndFire(ctx, 100, d.computeNext, creditFilter)
	if err != nil {
		d.logger.Error("dispatcher claim and fire", "error", err)
		return
	}
	if len(jobs) > 0 {
		d.logger.Info("dispatcher fired jobs", "count", len(jobs))
	}
}

// computeNext returns the next future run time for the schedule, skipping any missed runs.
// It returns an error if the expression is unparseable or can never fire again
// (e.g. "0 0 30 2 *"), for which cron's Next returns the zero time.
func (d *Dispatcher) computeNext(s *domain.Schedule) (time.Time, error) {
	sched, err := cron.ParseStandard(s.CronExpr)
	if err != nil {
		return time.Time{}, fmt.Errorf("parse cron expression %q: %w", s.CronExpr, domain.ErrInvalidCronExpr)
	}

	from := s.NextRunAt
	if now := time.Now(); from.Before(now) {
		from = now
	}
	next := sched.Next(from)
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron expression %q never fires: %w", s.CronExpr, domain.ErrInvalidCronExpr)
	}
	return next, nil
}
