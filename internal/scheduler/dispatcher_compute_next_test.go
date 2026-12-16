package scheduler

import (
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/ErlanBelekov/dist-job-scheduler/internal/domain"
)

type computeNextResult struct {
	next time.Time
	err  error
}

// runComputeNext fails the test instead of hanging if computeNext never returns.
func runComputeNext(t *testing.T, s *domain.Schedule) (time.Time, error) {
	t.Helper()
	d := &Dispatcher{logger: slog.Default()}
	done := make(chan computeNextResult, 1)
	go func() {
		next, err := d.computeNext(s)
		done <- computeNextResult{next, err}
	}()
	select {
	case r := <-done:
		return r.next, r.err
	case <-time.After(2 * time.Second):
		t.Fatalf("computeNext(%q) did not return within 2s", s.CronExpr)
		return time.Time{}, nil
	}
}

func TestComputeNext_NeverFiringExpr_ReturnsError(t *testing.T) {
	for _, expr := range []string{"0 0 30 2 *", "0 0 31 4 *", ", * * * *"} {
		t.Run(expr, func(t *testing.T) {
			for _, nextRunAt := range []time.Time{{}, time.Now().Add(-time.Minute)} {
				_, err := runComputeNext(t, &domain.Schedule{ID: "s1", CronExpr: expr, NextRunAt: nextRunAt})
				if !errors.Is(err, domain.ErrInvalidCronExpr) {
					t.Fatalf("NextRunAt=%v: err = %v, want ErrInvalidCronExpr", nextRunAt, err)
				}
			}
		})
	}
}

func TestComputeNext_UnparseableExpr_ReturnsError(t *testing.T) {
	_, err := runComputeNext(t, &domain.Schedule{ID: "s1", CronExpr: "not a cron", NextRunAt: time.Now()})
	if !errors.Is(err, domain.ErrInvalidCronExpr) {
		t.Fatalf("err = %v, want ErrInvalidCronExpr", err)
	}
}

func TestComputeNext_SkipsMissedRuns(t *testing.T) {
	now := time.Now()
	next, err := runComputeNext(t, &domain.Schedule{ID: "s1", CronExpr: "* * * * *", NextRunAt: now.Add(-24 * time.Hour)})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !next.After(now) || next.After(now.Add(time.Minute)) {
		t.Fatalf("next = %v, want within (now, now+1m]", next)
	}
}

func TestComputeNext_ZeroNextRunAt_DoesNotWalkFromYearOne(t *testing.T) {
	now := time.Now()
	next, err := runComputeNext(t, &domain.Schedule{ID: "s1", CronExpr: "* * * * *"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !next.After(now) {
		t.Fatalf("next = %v, want after now", next)
	}
}
