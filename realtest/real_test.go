// Package realtest runs the stores of leaderelection against real servers.
package realtest

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	leaderelection "github.com/Trysac/u242-leader-election"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

type pgxQuerier struct{ pool *pgxpool.Pool }

func (q pgxQuerier) QueryRow(ctx context.Context, query string, args ...any) leaderelection.Row {
	return q.pool.QueryRow(ctx, query, args...)
}

type redisEvaler struct{ c *redis.Client }

func (e redisEvaler) Eval(ctx context.Context, script string, keys []string, args ...any) (any, error) {
	return e.c.Eval(ctx, script, keys, args...).Result()
}

func stores(t *testing.T) map[string]leaderelection.Store {
	t.Helper()
	out := map[string]leaderelection.Store{}
	if url := os.Getenv("PG_URL"); url != "" {
		pool, err := pgxpool.New(t.Context(), url)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		if _, err := pool.Exec(t.Context(), leaderelection.SchemaSQL); err != nil {
			t.Fatal(err)
		}
		out["postgres"] = &leaderelection.PostgresStore{DB: pgxQuerier{pool}}
	}
	if addr := os.Getenv("REDIS_ADDR"); addr != "" {
		c := redis.NewClient(&redis.Options{Addr: addr})
		t.Cleanup(func() { _ = c.Close() })
		out["redis"] = &leaderelection.RedisStore{Client: redisEvaler{c}}
	}
	if len(out) == 0 {
		t.Skip("set PG_URL or REDIS_ADDR")
	}
	return out
}

func each(t *testing.T, f func(t *testing.T, s leaderelection.Store, name string)) {
	for kind, s := range stores(t) {
		t.Run(kind, func(t *testing.T) { f(t, s, fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())) })
	}
}

func acquire(t *testing.T, s leaderelection.Store, name, who string, ttl time.Duration) (leaderelection.Record, bool) {
	t.Helper()
	r, ok, err := s.TryAcquire(t.Context(), name, who, ttl)
	if err != nil {
		t.Fatal(err)
	}
	return r, ok
}

func TestLeaseLifecycle(t *testing.T) {
	each(t, func(t *testing.T, s leaderelection.Store, name string) {
		if r, ok := acquire(t, s, name, "a", time.Second); !ok || r.Holder != "a" || r.Term != 1 {
			t.Fatalf("first acquire: %+v %v", r, ok)
		}
		if r, ok := acquire(t, s, name, "a", time.Second); !ok || r.Term != 1 {
			t.Fatalf("a renewal keeps the term: %+v %v", r, ok)
		}
		if r, ok := acquire(t, s, name, "b", time.Second); ok || r.Holder != "a" || r.Term != 1 {
			t.Fatalf("a held lease is refused: %+v %v", r, ok)
		}
		if err := s.Release(t.Context(), name, "b"); err != nil {
			t.Fatal(err)
		}
		if _, ok := acquire(t, s, name, "b", time.Second); ok {
			t.Fatal("only the holder can release")
		}
		time.Sleep(1200 * time.Millisecond)
		if r, ok := acquire(t, s, name, "b", time.Second); !ok || r.Term != 2 {
			t.Fatalf("an expired lease moves with a higher term: %+v %v", r, ok)
		}
		if err := s.Release(t.Context(), name, "b"); err != nil {
			t.Fatal(err)
		}
		if r, ok := acquire(t, s, name, "b", time.Second); !ok || r.Term != 3 {
			t.Fatalf("acquiring again after a release raises the term: %+v %v", r, ok)
		}
	})
}

func TestOnlyOneOf50CandidatesWins(t *testing.T) {
	each(t, func(t *testing.T, s leaderelection.Store, name string) {
		for round := int64(1); round <= 20; round++ {
			var mu sync.Mutex
			var winners []string
			var wg sync.WaitGroup
			for i := range 50 {
				wg.Go(func() {
					who := fmt.Sprintf("c%d", i)
					r, ok, err := s.TryAcquire(t.Context(), name, who, time.Minute)
					if err != nil {
						t.Error(err)
					}
					if ok {
						mu.Lock()
						winners = append(winners, who)
						mu.Unlock()
						if r.Term != round {
							t.Errorf("round %d: term %d", round, r.Term)
						}
					}
				})
			}
			wg.Wait()
			if len(winners) != 1 {
				t.Fatalf("round %d: winners %v", round, winners)
			}
			if err := s.Release(t.Context(), name, winners[0]); err != nil {
				t.Fatal(err)
			}
		}
	})
}

// slowStore delays the answers of one candidate, like a congested network.
type slowStore struct {
	leaderelection.Store
	delay func() time.Duration
}

func (s slowStore) TryAcquire(ctx context.Context, name, who string, ttl time.Duration) (leaderelection.Record, bool, error) {
	r, ok, err := s.Store.TryAcquire(ctx, name, who, ttl)
	select {
	case <-time.After(s.delay()):
		return r, ok, err
	case <-ctx.Done():
		return leaderelection.Record{}, false, ctx.Err()
	}
}

func TestNeverTwoLeadersWhenTheStoreAnswersLate(t *testing.T) {
	each(t, func(t *testing.T, s leaderelection.Store, name string) {
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		start := time.Now()
		mk := func(who string, st leaderelection.Store) *leaderelection.Elector {
			e, err := leaderelection.NewElector(leaderelection.Config{Store: st, Name: name, Identity: who,
				LeaseDuration: time.Second, RenewInterval: 300 * time.Millisecond, RetryInterval: 20 * time.Millisecond})
			if err != nil {
				t.Fatal(err)
			}
			return e
		}
		// Every answer to "a" is late, and after 3 s its connection hangs.
		a := mk("a", slowStore{s, func() time.Duration {
			if time.Since(start) > 3*time.Second {
				return time.Hour
			}
			return 600 * time.Millisecond
		}})
		b := mk("b", s)
		var wg sync.WaitGroup
		wg.Go(func() { _ = a.Run(ctx) })
		time.Sleep(100 * time.Millisecond)
		wg.Go(func() { _ = b.Run(ctx) })
		both, aLed, bLed := 0, false, false
		for ctx.Err() == nil {
			la, lb := a.IsLeader(), b.IsLeader()
			aLed, bLed = aLed || la, bLed || lb
			if la && lb && a.IsLeader() {
				both++
			}
			time.Sleep(time.Millisecond)
		}
		wg.Wait()
		if !aLed || !bLed {
			t.Fatalf("the scenario needs both to lead at some point: a=%v b=%v", aLed, bLed)
		}
		if both > 0 {
			t.Fatalf("two leaders at once in %d samples", both)
		}
	})
}
