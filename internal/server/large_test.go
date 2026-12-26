package server

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"
)

// A transaction above the local WAL bound of 64 MiB commits through the
// protocol: new pages from many statements, and existing pages changed by
// one statement. SKYLITE_SOAK runs it near the limit of 1 GiB and past it.
func TestLargeTransaction(t *testing.T) {
	mib := 80
	if os.Getenv("SKYLITE_SOAK") != "" {
		mib = 1015
	}
	e, _ := newChanEnv(t, nil)
	tok, seq := e.open(t, "writer"), int64(0)
	try := func(op, sql string) answer {
		t.Helper()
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
		return a
	}
	run := func(op, sql string) {
		t.Helper()
		if a := try(op, sql); a.done() == nil {
			t.Fatalf("%s %s: %d %v", op, sql, a.status, a.frames)
		}
	}
	const row = "INSERT INTO t(v) SELECT zeroblob(1040000) FROM generate_series(1, %d)"
	run("execute", "CREATE TABLE t (k INTEGER PRIMARY KEY, n INTEGER DEFAULT 0 CHECK (n < 9), v BLOB)")
	run("begin", "")
	for n := mib; n > 0; n -= 40 {
		run("execute", fmt.Sprintf(row, min(n, 40)))
	}
	run("commit", "")
	// n changes too, so that SQLite must keep an undo journal for the CHECK.
	run("execute", "UPDATE t SET n = n + 1, v = zeroblob(1040001)")

	if mib < 1000 {
		return
	}
	run("begin", "")
	var last answer
	for range 30 {
		if last = try("execute", fmt.Sprintf(row, 40)); last.done() == nil {
			break
		}
	}
	if last.code() != "commit_failed" || last.err()["txn_state"] != "aborted" {
		t.Fatalf("a transaction above 1 GiB: %d %v, want commit_failed", last.status, last.frames)
	}
	run("rollback", "")
	run("execute", "INSERT INTO t(n) VALUES (7)")
	if a := e.post(t, "query", "reader", q("SELECT count(*), sum(length(v)), sum(n) FROM t")); strings.Join(a.rows(), "") != fmt.Sprintf("[%d,%d,%d]", mib+1, mib*1040001, mib+7) {
		t.Fatalf("after the refusal: %d %v", a.status, a.frames)
	}
}
