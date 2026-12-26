package leaderelection_test

import (
	"context"
	"testing"
	"time"

	leaderelection "github.com/Trysac/u242-leader-election"
)

// lateStore grants every lease, after a delay that the test can change.
type lateStore struct {
	now   *time.Time
	delay time.Duration
	hang  bool
}

func (s *lateStore) TryAcquire(ctx context.Context, _, who string, ttl time.Duration) (leaderelection.Record, bool, error) {
	if s.hang {
		<-ctx.Done()
		return leaderelection.Record{}, false, ctx.Err()
	}
	granted := *s.now
	*s.now = s.now.Add(s.delay)
	return leaderelection.Record{Holder: who, Term: 1, ExpiresAt: granted.Add(ttl)}, true, nil
}

func (*lateStore) Release(context.Context, string, string) error { return nil }

func newLateElector(t *testing.T, s *lateStore, lease time.Duration, stopped *int) *leaderelection.Elector {
	t.Helper()
	e, err := leaderelection.NewElector(leaderelection.Config{
		Store: s, Name: "jobs", Identity: "a",
		LeaseDuration: lease, RenewInterval: lease / 3, RetryInterval: lease / 10,
		Now:              func() time.Time { return *s.now },
		OnStoppedLeading: func() { *stopped++ },
	})
	if err != nil {
		t.Fatal(err)
	}
	return e
}

func TestDeadlineCountsFromBeforeTheRequest(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	stopped := 0
	s := &lateStore{now: &now, delay: 6 * time.Second}
	e := newLateElector(t, s, 10*time.Second, &stopped)
	if err := e.Step(context.Background()); err != nil || !e.IsLeader() {
		t.Fatalf("want a leader, got %v", err)
	}
	now = now.Add(4*time.Second - time.Nanosecond)
	if !e.IsLeader() {
		t.Fatal("the lease is still valid")
	}
	now = now.Add(time.Nanosecond)
	if e.IsLeader() {
		t.Fatal("the store's lease ended 10 s after the request, not after the answer")
	}
	s.delay = 10 * time.Second
	if err := e.Step(context.Background()); err == nil || e.IsLeader() {
		t.Fatal("a lease that is already over when it arrives must not make a leader")
	}
	if stopped != 1 {
		t.Fatalf("OnStoppedLeading ran %d times, want 1", stopped)
	}
}

func TestHungStoreCannotKeepALeader(t *testing.T) {
	now := time.Now()
	stopped := 0
	s := &lateStore{now: &now}
	e := newLateElector(t, s, 50*time.Millisecond, &stopped)
	if err := e.Step(context.Background()); err != nil {
		t.Fatal(err)
	}
	s.hang = true
	if err := e.Step(context.Background()); err == nil {
		t.Fatal("want the request to be cancelled at the lease deadline")
	}
	now = now.Add(50 * time.Millisecond)
	if err := e.Step(context.Background()); err == nil || e.IsLeader() || stopped != 1 {
		t.Fatalf("want one step-down, got leader=%v stopped=%d", e.IsLeader(), stopped)
	}
}
