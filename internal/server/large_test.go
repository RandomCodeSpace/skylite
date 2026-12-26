package server

import (
	"fmt"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// A transaction above the local WAL bound of 64 MiB commits through the
// protocol: new pages from many statements, and stored pages changed by few
// statements. SKYLITE_SOAK runs it near the limit of 1 GiB and past it.
func TestLargeTransaction(t *testing.T) {
	mib := 80
	if os.Getenv("SKYLITE_SOAK") != "" {
		mib = 1015
	}
	e, _ := newChanEnv(t, nil)
	tok, seq := e.open(t, "writer"), int64(0)
	try := func(op, sql string) answer {
		t.Helper()
		for deadline := time.Now().Add(time.Minute); ; time.Sleep(50 * time.Millisecond) {
			seq++
			body := ex(tok, seq, sql)
			if op != "execute" {
				body = fmt.Sprintf(`{"channel":%q,"seq":%d,"op":%q}`, tok, seq, op)
			}
			start := time.Now()
			a := e.post(t, "channel", "writer", body)
			if d := time.Since(start); d > time.Second {
				t.Logf("%s %s: %v", op, sql, d.Round(time.Millisecond))
			}
			if a.status != http.StatusServiceUnavailable || time.Now().After(deadline) {
				return a
			}
			seq-- // refused before acceptance
		}
	}
	// txn runs the statements in one transaction, again while maintenance
	// after a large commit rolls it back, and returns the last answer.
	txn := func(sql ...string) (a answer) {
		t.Helper()
		for range 20 {
			if a = try("begin", ""); a.done() == nil {
				t.Fatalf("begin: %d %v", a.status, a.frames)
			}
			for _, s := range sql {
				if a = try("execute", s); a.done() == nil {
					break
				}
			}
			if a.done() != nil {
				a = try("commit", "")
			}
			if a.done() != nil {
				return a
			}
			if a.err()["txn_state"] == "aborted" {
				if r := try("rollback", ""); r.done() == nil {
					t.Fatalf("rollback: %d %v", r.status, r.frames)
				}
			}
			if a.code() != "maintenance" {
				return a
			}
		}
		return a
	}
	commit := func(sql ...string) {
		t.Helper()
		if a := txn(sql...); a.done() == nil {
			t.Fatalf("%.60s: %d %v", sql[0], a.status, a.frames)
		}
	}
	inserts := func(mib int) (sql []string) {
		for ; mib > 0; mib -= 40 {
			sql = append(sql, fmt.Sprintf("INSERT INTO t(v) SELECT zeroblob(1040000) FROM generate_series(1, %d)", min(mib, 40)))
		}
		return sql
	}
	commit("CREATE TABLE t (k INTEGER PRIMARY KEY, n INTEGER DEFAULT 0 CHECK (n < 9), v BLOB)")
	commit(inserts(mib)...)
	// n changes too, so that SQLite must keep an undo journal for the CHECK.
	// Two statements, so that each stays within the statement time.
	const update = "UPDATE t SET n = n + 1, v = zeroblob(1040001) WHERE k %% 2 = %d"
	commit(fmt.Sprintf(update, 0), fmt.Sprintf(update, 1))
	if mib < 1000 {
		return
	}
	if a := txn(inserts(1100)...); a.code() != "commit_failed" {
		t.Fatalf("a transaction above 1 GiB: %d %v, want commit_failed", a.status, a.frames)
	}
	commit("INSERT INTO t(n) VALUES (7)")
	if a := e.post(t, "query", "reader", q("SELECT count(*), sum(length(v)), sum(n) FROM t")); strings.Join(a.rows(), "") != fmt.Sprintf("[%d,%d,%d]", mib+1, mib*1040001, mib+7) {
		t.Fatalf("after the refusal: %d %v", a.status, a.frames)
	}
}
