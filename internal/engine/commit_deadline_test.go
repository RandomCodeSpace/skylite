package engine

import (
	"context"
	"errors"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/RandomCodeSpace/skylite/internal/format"
	"github.com/RandomCodeSpace/skylite/internal/storage"
)

// Hold the resolving read as well as creates.
type commitHangStore struct{ *hangStore }

func (s commitHangStore) Get(ctx context.Context, key string) (io.ReadCloser, storage.Info, error) {
	if isCommit(key) {
		if err := s.wait(ctx, "get", key); err != nil {
			return nil, storage.Info{}, err
		}
	}
	return s.Store.Get(ctx, key)
}

// ADR 0005, requirement 14. The caller cancels at the commit point. The
// create, any retry and the read of an occupied name share the engine's
// deadline, including the time already spent on a lost reply.
func TestCommitResolutionDeadline(t *testing.T) {
	for _, tc := range []struct {
		name  string
		first fault
		calls []string
		stall bool
	}{
		{"create", fault{}, []string{"create"}, true},
		{"retry after unknown", fault{unknownNone: true}, []string{"create", "create"}, true},
		{"readback", fault{drop: true}, []string{"create", "create", "get"}, true},
		{"resolved despite cancellation", fault{drop: true}, []string{"create", "create", "get"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				st, keys, o := newDatabase(t, 1024)
				st.setRule(commitRules(tc.first, fault{}))
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var calls []string
				var start time.Time
				hs := newHangStore(st, func(call context.Context, op string) bool {
					if op == "getrange" {
						return false
					}
					if len(calls) == 0 {
						start = time.Now()
						cancel()
					}
					calls = append(calls, op)
					if d, ok := call.Deadline(); !ok || d.Sub(start) != 20*time.Second {
						t.Errorf("%s deadline = %v, want 20s from first create", op, d)
						return false
					}
					time.Sleep(time.Second)
					return tc.stall && len(calls) == len(tc.calls)
				})
				l := lead(t, commitHangStore{hs}, keys, o, testConfig())
				c := open(t, l)
				txn, err := c.Run(ctx, newID(), func(db *sqlite3.Conn) error {
					return db.Exec("CREATE TABLE t(x)")
				})
				if !slices.Equal(calls, tc.calls) {
					t.Fatalf("storage calls %v, want %v", calls, tc.calls)
				}
				if !tc.stall {
					if err != nil || txn != o.Head+1 || l.Head() != txn {
						t.Fatalf("commit after cancellation: %d, %v (head %d)", txn, err, l.Head())
					}
					return
				}
				if elapsed := time.Since(start); elapsed != 20*time.Second || txn != 0 ||
					!errors.Is(err, ErrUnknown) || errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrStopped) || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("commit after %v: %d, %v, want unknown and stopped at 20s", elapsed, txn, err)
				}
				if !errors.Is(l.Admits(), ErrStopped) || l.Head() != o.Head {
					t.Fatalf("after timeout: admits %v, head %d", l.Admits(), l.Head())
				}
				if _, err := exec(c, "CREATE TABLE other(x)"); !errors.Is(err, ErrStopped) {
					t.Fatalf("write after timeout: %v", err)
				}
			})
		})
	}
}

// Storage can return success even as the deadline expires. The commit is
// durable, but the leader did not resolve it within the bound.
func TestCommitReplyAtDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		st, keys, o := newDatabase(t, 1024)
		l := lead(t, st, keys, o, testConfig())
		c := open(t, l)
		reply := newGate()
		st.setRule(commitRules(fault{after: reply}))
		time.AfterFunc(commitTimeout, reply.open)
		txn, err := exec(c, "BEGIN; CREATE TABLE t(x); INSERT INTO t VALUES (1); COMMIT")
		if txn != 0 || !errors.Is(err, ErrUnknown) || errors.Is(err, ErrNotCommitted) || !errors.Is(l.Err(), ErrStopped) {
			t.Fatalf("late success: %d, %v, leader %v", txn, err, l.Err())
		}
		if got := rows(t, durable(t, st.Store, keys, 0)); got != "1" {
			t.Fatalf("durable table: %s", got)
		}
	})
}

// A commit of the largest size has time for a slow upload; a small one keeps
// the 20 s of ADR 0005, requirement 14.
func TestCommitBound(t *testing.T) {
	for size, want := range map[int64]time.Duration{144: 20 * time.Second, commitRate: 21 * time.Second, format.MaxCommitSize: 276 * time.Second} {
		if got := commitBound(size); got != want {
			t.Errorf("%d bytes: %v, want %v", size, got, want)
		}
	}
	synctest.Test(t, func(t *testing.T) {
		st, keys, o := newDatabase(t, 4096)
		var left time.Duration
		hs := newHangStore(st, func(call context.Context, op string) bool {
			if op == "create" {
				d, _ := call.Deadline()
				left = time.Until(d)
			}
			return false
		})
		c := open(t, lead(t, commitHangStore{hs}, keys, o, testConfig()))
		mustRun(t, c, "CREATE TABLE t(v)")
		mustRun(t, c, "INSERT INTO t VALUES (zeroblob(9000000))")
		if left != 22*time.Second {
			t.Errorf("a commit of 9 MB has %v, want 22s", left)
		}
	})
}
