package engine

// Tests for "Limits and size" in record 0004, and the maintenance of
// decision 10.

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"

	"github.com/RandomCodeSpace/skylite/internal/format"
)

// waitMaintenance waits until no maintenance runs.
func waitMaintenance(t *testing.T, l *Leader) {
	t.Helper()
	stop := time.AfterFunc(30*time.Second, func() { panic("maintenance did not finish within 30s") })
	defer stop.Stop()
	l.cmu.Lock()
	defer l.cmu.Unlock()
	for l.maintaining && l.stopped == nil {
		l.cond.Wait()
	}
}

func startMaintenance(l *Leader) {
	l.cmu.Lock()
	l.startMaintenance()
	l.cmu.Unlock()
}

// Covers: Limits and size, "The maximum transaction size is enforced while a
// transaction's frames spill, including at the commit frame: the
// transaction rolls back, nothing is uploaded, and the next transaction
// works". No maintenance starts, so another connection's open read
// transaction is untouched.
func TestTransactionLimitWhileSpilling(t *testing.T) {
	const big = "INSERT INTO t SELECT value, printf('%0900d', value) FROM generate_series(1, 200)"
	// Measure the commit object, on a leader with room.
	st, keys, o := newDatabase(t, 1024)
	c := open(t, lead(t, st, keys, o, testConfig()))
	mustRun(t, c, "CREATE TABLE t(k INTEGER PRIMARY KEY, v)")
	txn := mustRun(t, c, big)
	info, err := st.Store.Head(context.Background(), keys.Commit(o.DB, txn))
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name  string
		limit int64
		sql   string
	}{
		{"while spilling", info.Size / 2, "PRAGMA cache_size=5; " + big},
		{"at the commit frame", info.Size - 1, big},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, keys, o := newDatabase(t, 1024)
			cfg := testConfig()
			cfg.MaxCommit = tc.limit
			l := lead(t, st, keys, o, cfg)
			c, reader := open(t, l), open(t, l)
			mustRun(t, c, "CREATE TABLE t(k INTEGER PRIMARY KEY, v)")
			if _, err := reader.Run(context.Background(), nil, func(db *sqlite3.Conn) error { return db.Exec("BEGIN; SELECT count(*) FROM t") }); err != nil {
				t.Fatal(err)
			}
			st.resetCounts()
			l.cmu.Lock()
			most := l.wal.end + l.maxFrames()
			l.cmu.Unlock()
			l.fault = func(file, op string, off int64, n int) error {
				if file == "wal" && op == "write" && off+int64(n) > most {
					t.Errorf("a WAL write to %d, above %d", off+int64(n), most)
				}
				return nil
			}
			txn, err := c.Run(context.Background(), newID(), func(db *sqlite3.Conn) error {
				err := db.Exec(tc.sql)
				if !db.GetAutocommit() {
					return fmt.Errorf("transaction left open: %w", err)
				}
				return err
			})
			if txn != 0 || !errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrTooLarge) || errors.Is(err, ErrRetry) {
				t.Fatalf("over the limit: %d, %v", txn, err)
			}
			if _, creates, _ := st.counts(); creates != 0 {
				t.Fatalf("%d creates over the limit", creates)
			}
			if err := l.Admits(); err != nil {
				t.Fatalf("a transaction over the limit started maintenance: %v", err)
			}
			if _, err := reader.Run(context.Background(), nil, func(db *sqlite3.Conn) error {
				if db.GetAutocommit() {
					return errors.New("the read transaction was rolled back")
				}
				return db.Exec("SELECT count(*) FROM t; COMMIT")
			}); err != nil {
				t.Fatalf("the other connection's transaction: %v", err)
			}
			mustRun(t, c, "INSERT INTO t VALUES (1, 'next')")
			if got := mustQuery(t, durable(t, st.Store, keys, 0), "SELECT count(*) FROM t"); got[0] != "1" {
				t.Fatalf("durable rows %v", got)
			}
		})
	}
}

// SQLite writes the last page of a commit as a new frame, even if the
// transaction spilled that page before. That frame does not count against
// the limit.
func TestTransactionLimitRewrittenPage(t *testing.T) {
	run := func(limit int64) (int64, int64, error) {
		st, keys, o := newDatabase(t, 4096)
		cfg := testConfig()
		cfg.MaxCommit = limit
		l := lead(t, st, keys, o, cfg)
		c := open(t, l)
		mustRun(t, c, "CREATE TABLE t(v)")
		for range 2 {
			mustRun(t, c, "INSERT INTO t SELECT zeroblob(4000) FROM generate_series(1, 15)")
		}
		l.cmu.Lock()
		start := l.wal.end
		l.cmu.Unlock()
		const update = "UPDATE t SET v = randomblob(4000);"
		txn, err := exec(c, "PRAGMA cache_size=5; BEGIN;"+update+update+update+"COMMIT")
		if err != nil {
			return 0, 0, err
		}
		info, err := st.Store.Head(context.Background(), keys.Commit(o.DB, txn))
		if err != nil {
			t.Fatal(err)
		}
		l.cmu.Lock()
		defer l.cmu.Unlock()
		return info.Size, (l.wal.end - start) / (l.ps + frameHeaderSize), nil
	}
	size, frames, err := run(0)
	if err != nil {
		t.Fatal(err)
	}
	if pages := (size - format.CommitHeaderSize) / (4096 + 20); frames != pages+1 {
		t.Fatalf("%d frames for %d pages: the test needs one page written twice", frames, pages)
	}
	if _, _, err := run(size); err != nil {
		t.Fatalf("a commit object of exactly the limit: %v", err)
	}
}

// Covers: Limits and size, "A transaction may pass the local WAL bound; the
// next one is refused and maintenance resets the WAL", and "A WAL that a
// large transaction grew shrinks when it restarts".
func TestWALBound(t *testing.T) {
	const bound = 64 << 10
	setup := func(t *testing.T) (*Leader, *Conn) {
		st, keys, o := newDatabase(t, 1024)
		cfg := testConfig()
		cfg.WALBound = bound
		l := lead(t, st, keys, o, cfg)
		c := open(t, l)
		mustRun(t, c, "CREATE TABLE t(v)")
		return l, c
	}
	size := func(l *Leader) int64 {
		fi, err := os.Stat(l.path + "-wal")
		if err != nil {
			t.Fatal(err)
		}
		return fi.Size()
	}
	t.Run("next transaction", func(t *testing.T) {
		l, c := setup(t)
		mustRun(t, c, "INSERT INTO t VALUES (zeroblob(200000))")
		if _, err := exec(c, "INSERT INTO t VALUES (1)"); !errors.Is(err, ErrRetry) || !errors.Is(err, ErrNotCommitted) {
			t.Fatalf("a transaction that begins above the WAL bound: %v", err)
		}
		waitMaintenance(t, l)
		if n := size(l); n != 0 {
			t.Fatalf("the WAL holds %d bytes after maintenance", n)
		}
		mustRun(t, c, "INSERT INTO t VALUES (1)")
	})
	t.Run("restart", func(t *testing.T) {
		l, c := setup(t)
		// Over 1,000 pages, so the commit's own checkpoint copies the WAL.
		mustRun(t, c, "INSERT INTO t VALUES (zeroblob(2000000))")
		if n := size(l); n < 2000000 {
			t.Fatalf("the WAL holds %d bytes after a large transaction", n)
		}
		mustRun(t, c, "INSERT INTO t VALUES (1)")
		if n := size(l); n > bound {
			t.Fatalf("the WAL holds %d bytes after it restarted, above %d", n, bound)
		}
	})
}

// Covers: Limits and size, "The WAL grows under a long reader on the
// leader ... The leader refuses client writes at the bounds; once the
// reader ends, the engine's own TRUNCATE checkpoint resets the WAL, the
// base version advances, ... with client writes refused throughout; then
// writes resume"; Interleavings, "Maintenance while writes are refused";
// decision 10, steps 1, 5, 6, 7 (up to compaction) and 8, with steps 1 and
// 5 as ADR 0005 amends them: new reads are refused too, and running ones
// end.
func TestMaintenanceAfterLongReader(t *testing.T) {
	st, keys, o := newDatabase(t, 1024)
	cfg := testConfig()
	cfg.WALBound = 512 << 10
	l := lead(t, st, keys, o, cfg)
	w, reader := open(t, l), open(t, l)
	or := newOracle(t)
	apply := func(sql string) error {
		_, err := exec(w, sql)
		if err == nil {
			or.exec(t, sql)
		}
		return err
	}
	if err := apply("CREATE TABLE t(k INTEGER PRIMARY KEY, v)"); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Run(context.Background(), nil, func(db *sqlite3.Conn) error {
		if err := db.Exec("BEGIN"); err != nil {
			return err
		}
		_, err := query(db, "SELECT count(*) FROM t")
		return err
	}); err != nil {
		t.Fatal(err)
	}
	// The reader holds every checkpoint back; the WAL grows to its bound.
	truncating := newGate()
	t.Cleanup(truncating.open) // so that a failure below does not hang Close
	l.fault = func(file, op string, off int64, n int) error {
		if file == "wal" && op == "truncate" && off == 0 {
			truncating.wait()
		}
		return nil
	}
	var refused error
	for i := 0; refused == nil; i++ {
		refused = apply(fmt.Sprintf("INSERT INTO t VALUES (%d, printf('%%0900d', %d))", i, i))
		if i > 1000 {
			t.Fatal("the WAL bound never refused a write")
		}
	}
	if !errors.Is(refused, ErrRetry) || !errors.Is(refused, ErrNotCommitted) {
		t.Fatalf("at the WAL bound: %v", refused)
	}
	<-truncating.reached
	// Maintenance holds the TRUNCATE checkpoint: client writes are refused.
	if _, err := exec(open(t, l), "INSERT INTO t VALUES (-1, 'refused')"); !errors.Is(err, ErrRetry) {
		t.Fatalf("a write during maintenance: %v", err)
	}
	// So are reads, from admission closing to readmission (ADR 0005's
	// amendment of decision 10, steps 1 and 5).
	if _, err := open(t, l).Run(context.Background(), nil, func(db *sqlite3.Conn) error {
		_, err := query(db, "SELECT count(*) FROM t")
		return err
	}); !errors.Is(err, ErrRetry) || !errors.Is(err, ErrNotCommitted) {
		t.Fatalf("a read during maintenance: %v", err)
	}
	truncating.open()
	waitMaintenance(t, l)
	l.fault = nil
	if l.base != l.Head() {
		t.Fatalf("base version %d after the TRUNCATE checkpoint, head %d", l.base, l.Head())
	}
	if _, err := reader.Run(context.Background(), nil, func(db *sqlite3.Conn) error { return nil }); !errors.Is(err, ErrRetry) {
		t.Fatalf("the long reader after maintenance: %v, want rolled back", err)
	}
	if err := apply("INSERT INTO t VALUES (100000, 'resumed')"); err != nil {
		t.Fatalf("writes did not resume: %v", err)
	}
	exp := mustDump(t, or.db)
	if got := mustDump(t, durable(t, st.Store, keys, 0)); got != exp {
		t.Fatal("durable state differs from the oracle")
	}
	if got := dumpConn(t, open(t, l)); got != exp {
		t.Fatal("the leader differs from the oracle")
	}
}

// Covers: Limits and size, "Maintenance with an idle open write
// transaction that holds the writer lock, and with a writer queued for the
// lock before admission closed: each is rolled back and its client told
// not committed with a retryable reason, the TRUNCATE checkpoint
// completes, and maintenance finishes, each within a time bound. A commit
// already in its upload when admission closes completes or fails by the
// normal rules, and a commit that reaches its commit point after creates
// were stopped fails there with nothing sent to storage. No acknowledged
// transaction is lost and no client is told not committed for a
// transaction in the history"; Interleavings, "Maintenance with an
// admitted writer (fourth review)"; decision 10, steps 2, 3 and 4.
func TestMaintenanceRollsBackWriters(t *testing.T) {
	t.Run("idle and queued writers", func(t *testing.T) {
		st, keys, _, l, w := setup(t)
		idle, queued := open(t, l), open(t, l)
		if _, err := idle.Run(context.Background(), nil, func(db *sqlite3.Conn) error {
			return db.Exec("BEGIN IMMEDIATE; INSERT INTO t VALUES (10)")
		}); err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{})
		queuedDone := make(chan error)
		go func() {
			_, err := queued.Run(context.Background(), newID(), func(db *sqlite3.Conn) error {
				close(started)
				return db.Exec("BEGIN IMMEDIATE; INSERT INTO t VALUES (20); COMMIT")
			})
			queuedDone <- err
		}()
		<-started
		startMaintenance(l)
		if err := <-queuedDone; !errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrRetry) {
			t.Fatalf("queued writer: %v", err)
		}
		waitMaintenance(t, l)
		if _, err := idle.Run(context.Background(), nil, func(*sqlite3.Conn) error { return nil }); !errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrRetry) {
			t.Fatalf("idle writer: %v", err)
		}
		if l.base != l.Head() {
			t.Fatalf("base %d, head %d: the TRUNCATE checkpoint did not complete", l.base, l.Head())
		}
		mustRun(t, w, "INSERT INTO t VALUES (1)")
		if got := rows(t, durable(t, st.Store, keys, 0)); got != "0,1" {
			t.Fatalf("durable rows %s", got)
		}
	})
	t.Run("commit in its upload", func(t *testing.T) {
		st, keys, _, l, w := setup(t)
		held := newGate()
		st.setRule(commitRules(fault{before: held}, fault{}))
		done := make(chan error)
		go func() {
			_, err := exec(w, "INSERT INTO t VALUES (1)")
			done <- err
		}()
		<-held.reached
		startMaintenance(l)
		held.open()
		if err := <-done; err != nil {
			t.Fatalf("the commit in its upload: %v", err)
		}
		waitMaintenance(t, l)
		if got := rows(t, durable(t, st.Store, keys, 0)); got != "0,1" {
			t.Fatalf("durable rows %s", got)
		}
	})
	t.Run("commit point after creates stopped", func(t *testing.T) {
		st, keys, _, l, w := setup(t)
		l.cmu.Lock()
		l.noCreates = true
		l.cmu.Unlock()
		st.resetCounts()
		if _, err := exec(w, "INSERT INTO t VALUES (1)"); !errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrRetry) {
			t.Fatalf("commit after creates stopped: %v", err)
		}
		if _, creates, _ := st.counts(); creates != 0 {
			t.Fatalf("%d creates after creates stopped", creates)
		}
		l.cmu.Lock()
		l.noCreates = false
		l.cmu.Unlock()
		mustRun(t, w, "INSERT INTO t VALUES (2)")
		if got := rows(t, durable(t, st.Store, keys, 0)); got != "0,2" {
			t.Fatalf("durable rows %s", got)
		}
	})
}

// Covers: Limits and size, "The tail bound counts epoch bumps. A tail filled
// by failed takeovers is cleared by one completed takeover and one
// compaction": a log tail filled by takeovers refuses reads and writes and
// starts maintenance, with an error that says a retry can help; while no
// compaction can publish, they stay refused; once one can, service returns.
func TestTailBoundCountsBumps(t *testing.T) {
	fastCompaction(t)
	st, keys, _ := newDatabase(t, 4096)
	blockCompaction(st, keys)
	takeOffice(t, st.Store, keys)
	o := takeOffice(t, st.Store, keys) // bumps at 2, 3 and 4: a tail of 4 above manifest 0
	cfg := testConfig()
	cfg.TailBound = o.Head
	l := lead(t, st, keys, o, cfg)
	c := open(t, l)
	atBound := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrTailBound) || !errors.Is(err, ErrNotCommitted) || !errors.Is(err, ErrRetry) || strings.Contains(err.Error(), "maintenance") {
			t.Fatalf("%s at the tail bound: %v", what, err)
		}
	}
	read := func() error {
		_, err := c.Run(context.Background(), nil, func(db *sqlite3.Conn) error {
			_, err := query(db, "SELECT count(*) FROM sqlite_schema")
			return err
		})
		return err
	}
	// A leader that takes office at the bound refuses from the start, a
	// read as well as a write.
	atBound("a read", read())
	_, err := exec(c, "CREATE TABLE t(x)")
	atBound("a write", err)
	waitMaintenance(t, l)
	_, err = exec(c, "CREATE TABLE t(x)")
	atBound("a write after maintenance", err)
	atBound("a read after maintenance", read())
	if ids := commitIDs(t, st.Store, keys, o.DB, o.Head+1); len(ids) != 0 {
		t.Fatalf("objects above the tail bound: %v", ids)
	}

	// A leader that reaches the bound: the commit that reaches it stands and
	// starts maintenance, which does not readmit.
	cfg.TailBound = o.Head + 2
	l = lead(t, st, keys, takeOffice(t, st.Store, keys), cfg) // a tail of 5
	c = open(t, l)
	mustRun(t, c, "CREATE TABLE t(x)")
	atBound("a read straight after the commit that reached the bound", read())
	_, err = exec(c, "INSERT INTO t VALUES (1)")
	atBound("a write", err)
	waitMaintenance(t, l)
	l.cmu.Lock()
	closed := l.admitClosed
	l.cmu.Unlock()
	if !closed {
		t.Fatal("maintenance readmitted at the tail bound")
	}
	atBound("a read after maintenance", read())

	// The commit point refuses at the bound too: a second commit in the Run
	// whose first commit reached it.
	o = takeOffice(t, st.Store, keys)
	cfg.TailBound = o.Head + 1
	l = lead(t, st, keys, o, cfg)
	c = open(t, l)
	txn, err := c.Run(context.Background(), newID(), func(db *sqlite3.Conn) error {
		if err := db.Exec("CREATE TABLE u(x)"); err != nil {
			return err
		}
		// The maintenance the first commit started must not interrupt the
		// second statement before it reaches the commit point.
		db.SetInterrupt(context.Background())
		return db.Exec("INSERT INTO u VALUES (1)")
	})
	if txn == 0 || err == nil || !strings.Contains(err.Error(), "tail is at its bound") || strings.Contains(err.Error(), "maintenance") || strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("a second commit in the Run that reached the bound: %d, %v", txn, err)
	}
	atBound("a read after it", read())

	// Once a compaction can publish, the leader serves again: the
	// background compaction readmits, after maintenance has ended.
	waitMaintenance(t, l)
	st.setRule(nil)
	eventually(t, "a read once compaction can publish", func() bool { return read() == nil })
	mustRun(t, c, "INSERT INTO u VALUES (2)")
}

// Covers: Limits and size, the refusal at the tail bound: a Run the bound's
// maintenance interrupted, with or without a transaction open, a connection
// whose transaction it rolled back, and one whose transaction an earlier
// maintenance rolled back are told ErrTailBound, with ErrRetry, while no
// compaction can publish.
func TestTailBoundAfterMaintenanceEnds(t *testing.T) {
	ctx := context.Background()
	st, keys, o := newDatabase(t, 4096)
	blockCompaction(st, keys)
	cfg := testConfig()
	cfg.TailBound = o.Head + 2
	l := lead(t, st, keys, o, cfg)
	a, early, idle := open(t, l), open(t, l), open(t, l)
	mustRun(t, a, "CREATE TABLE t(x)")
	inTxn := func(c *Conn) {
		t.Helper()
		if _, err := c.Run(ctx, nil, func(db *sqlite3.Conn) error { return db.Exec("BEGIN; SELECT count(*) FROM t") }); err != nil {
			t.Fatal(err)
		}
	}
	// Maintenance below the bound: a retry can succeed.
	inTxn(early)
	startMaintenance(l)
	waitMaintenance(t, l)
	if _, err := exec(early, "SELECT 1"); !errors.Is(err, ErrRetry) {
		t.Fatalf("below the bound, the connection whose transaction maintenance rolled back: %v", err)
	}
	inTxn(idle)
	var running []chan error
	for _, begin := range []string{"SELECT 1", "BEGIN; SELECT count(*) FROM t"} {
		r := open(t, l)
		entered, done := make(chan struct{}), make(chan error, 1)
		go func() {
			_, err := r.Run(ctx, nil, func(db *sqlite3.Conn) error {
				if err := db.Exec(begin); err != nil {
					return err
				}
				close(entered)
				_, err := query(db, spin)
				return err
			})
			done <- err
		}()
		<-entered
		running = append(running, done)
	}
	mustRun(t, a, "INSERT INTO t VALUES (1)") // reaches the bound
	tailBound := func(what string, err error) {
		t.Helper()
		if !errors.Is(err, ErrTailBound) || !errors.Is(err, ErrRetry) {
			t.Fatalf("%s: %v", what, err)
		}
	}
	for i, done := range running {
		tailBound(fmt.Sprintf("interrupted Run %d", i), <-done)
	}
	waitMaintenance(t, l)
	_, err := exec(idle, "SELECT 1")
	tailBound("the connection whose transaction maintenance rolled back", err)
	_, err = exec(early, "SELECT 1")
	tailBound("the connection whose transaction maintenance rolled back below the bound", err)
}

// Covers: Limits and size, "A reader's walk is bounded ... The leader's
// tail bound is at most half of each": Lead refuses a larger TailBound, and
// a leader inside its bounds, on commits or on page entries, never writes a
// tail that a fresh Open refuses. The reader's limits are lowered so that
// the leader reaches its own in a few commits, and no compaction publishes.
func TestLeaderTailWithinReaderLimits(t *testing.T) {
	st, keys, o := newDatabase(t, 1024)
	cfg := testConfig()
	cfg.TailBound = 1<<15 + 1
	if _, err := Lead(context.Background(), st, keys, t.TempDir(), o, cfg); err == nil {
		t.Fatal("Lead accepted a tail bound above 32,768")
	}
	oldTail, oldPages := maxTail, maxTailPages
	maxTail, maxTailPages = 16, 64
	t.Cleanup(func() { maxTail, maxTailPages = oldTail, oldPages })
	for _, tc := range []struct {
		name string
		sql  string // each commit's statement
	}{
		{"commits", "INSERT INTO t VALUES (1)"},
		{"page entries", "INSERT INTO t SELECT randomblob(900) FROM generate_series(1, 16)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st, keys, o := newDatabase(t, 1024)
			blockCompaction(st, keys)
			cfg := testConfig()
			cfg.TailBound = uint64(maxTail / 2) //nolint:gosec // lowered above
			l := lead(t, st, keys, o, cfg)
			c := open(t, l)
			mustRun(t, c, "CREATE TABLE t(x)")
			var err error
			for i := 0; err == nil; i++ {
				if i > maxTail {
					t.Fatal("the leader never reached its tail bound")
				}
				_, err = exec(c, tc.sql)
			}
			if !errors.Is(err, ErrTailBound) {
				t.Fatalf("at the bound: %v", err)
			}
			if _, err := Open(context.Background(), st.Store, keys, nil, 0); err != nil {
				t.Fatalf("a fresh Open of the leader's tail: %v", err)
			}
		})
	}
}

// Covers: Limits and size, "The leader's tail bound is at most half of
// each", for page entries a takeover finds: a leader that takes office over
// a tail at its entry bound refuses commits, so a fresh Open of the tail
// still works. No compaction publishes.
func TestTakeoverOverFullTail(t *testing.T) {
	oldTail, oldPages := maxTail, maxTailPages
	maxTail, maxTailPages = 64, 64
	t.Cleanup(func() { maxTail, maxTailPages = oldTail, oldPages })
	st, keys, o := newDatabase(t, 1024)
	blockCompaction(st, keys)
	cfg := testConfig()
	cfg.TailBound = uint64(maxTail / 2) //nolint:gosec // lowered above
	l := lead(t, st, keys, o, cfg)
	c := open(t, l)
	mustRun(t, c, "CREATE TABLE t(x)")
	const sql = "INSERT INTO t SELECT randomblob(900) FROM generate_series(1, 16)"
	var err error
	for i := 0; err == nil; i++ {
		if i > maxTail {
			t.Fatal("the leader never reached its tail bound")
		}
		_, err = exec(c, sql)
	}
	l.cmu.Lock()
	pages := l.tailPages
	l.cmu.Unlock()
	if !errors.Is(err, ErrTailBound) || pages < maxTailPages/2 {
		t.Fatalf("at the bound: %v, with %d page entries", err, pages)
	}
	_ = l.Close()
	c = open(t, lead(t, st, keys, takeOffice(t, st.Store, keys), cfg))
	if _, err := exec(c, sql); !errors.Is(err, ErrTailBound) {
		t.Fatalf("a commit after the takeover: %v", err)
	}
	if _, err := Open(context.Background(), st.Store, keys, nil, 0); err != nil {
		t.Fatalf("a fresh Open of the tail: %v", err)
	}
}

// Covers: Limits and size, "A transaction above the maximum size fails
// with a clear error and leaves nothing in storage. VACUUM on a database
// above the maximum commit size fails that way." The limit is lowered for
// the default run; SKYLITE_SOAK=1 runs it at 1 GiB.
func TestTransactionTooLarge(t *testing.T) {
	cfg, limit, blob := testConfig(), int64(256<<10), "zeroblob(300000)"
	if os.Getenv("SKYLITE_SOAK") == "" {
		cfg.MaxCommit = limit
	} else {
		blob, cfg.MaxMemory = "zeroblob(600000000)), (zeroblob(600000000)", 4<<30
	}
	st, keys, o := newDatabase(t, 4096)
	l := lead(t, st, keys, o, cfg)
	c := open(t, l)
	mustRun(t, c, "CREATE TABLE t(v)")
	st.resetCounts()
	_, err := exec(c, "INSERT INTO t VALUES ("+blob+")")
	if !errors.Is(err, ErrTooLarge) || !errors.Is(err, ErrNotCommitted) || !strings.Contains(err.Error(), "commit object") {
		t.Fatalf("an oversized transaction: %v", err)
	}
	if _, creates, _ := st.counts(); creates != 0 {
		t.Fatalf("%d creates for an oversized transaction", creates)
	}
	if os.Getenv("SKYLITE_SOAK") != "" {
		return
	}
	// A database above the limit, built in commits below it: VACUUM
	// rewrites it in one transaction.
	for range 12 {
		mustRun(t, c, "INSERT INTO t VALUES (zeroblob(60000))")
	}
	mustRun(t, c, "DELETE FROM t WHERE rowid % 2 = 0")
	st.resetCounts()
	if _, err := exec(c, "VACUUM"); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("VACUUM above the limit: %v", err)
	}
	if _, creates, _ := st.counts(); creates != 0 {
		t.Fatalf("%d creates for VACUUM", creates)
	}
	if got := mustQuery(t, durable(t, st.Store, keys, 0), "SELECT count(*) FROM t"); got[0] != "6" {
		t.Fatalf("durable rows %v", got)
	}
}

// Covers: Invariants, "Transaction numbers and epochs at their maximum
// value stop the database instead of wrapping" (for the leader, whose
// epoch is fixed, the transaction number).
func TestMaxTransactionNumberStops(t *testing.T) {
	_, _, _, l, c := setup(t)
	l.cmu.Lock()
	l.head = 1<<63 - 2 // ADR 0005, requirement 13
	l.manifestTxn = l.head - 1
	l.cmu.Unlock()
	if txn, err := exec(c, "INSERT INTO t VALUES (1)"); txn != 1<<63-1 || err != nil {
		t.Fatalf("commit of the last transaction number: %d, %v", txn, err)
	}
	if _, err := exec(c, "INSERT INTO t VALUES (2)"); !errors.Is(err, ErrNotCommitted) {
		t.Fatalf("commit after the last transaction number: %v", err)
	}
	if !errors.Is(l.Err(), ErrStopped) {
		t.Fatal("the leader did not stop at the last transaction number")
	}
}

// Covers: Commit outcomes, "A client is told exactly one of committed, not
// committed or unknown, and never not committed for a commit that is in the
// history", for a Run whose commit completed before maintenance interrupted
// the rest of it.
func TestMaintenanceAfterCommitInSameRun(t *testing.T) {
	st, keys, _, l, c := setup(t)
	// The deadline ends the statement if maintenance does not.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	txn, err := c.Run(ctx, newID(), func(db *sqlite3.Conn) error {
		if err := db.Exec("INSERT INTO t VALUES (1)"); err != nil {
			return err
		}
		startMaintenance(l)
		// Runs until maintenance interrupts it.
		_, err := query(db, spin)
		return err
	})
	if ctx.Err() != nil {
		t.Fatal("maintenance did not interrupt the running statement")
	}
	if txn == 0 || errors.Is(err, ErrNotCommitted) {
		t.Fatalf("Run: %d, %v; want the commit reported, not \"not committed\"", txn, err)
	}
	if err == nil {
		t.Fatal("the interrupted statement's error was lost")
	}
	waitMaintenance(t, l)
	if got := rows(t, durable(t, st.Store, keys, 0)); got != "0,1" {
		t.Fatalf("durable rows %s", got)
	}
}

// Covers: Limits and size, "Maximum transaction size", at the limit
// itself: a commit object of exactly the maximum size commits and one byte
// less refuses it; and the limit in use by default is the format's 1 GiB.
func TestCommitSizeLimit(t *testing.T) {
	try := func(limit int64) (int64, error) {
		st, keys, o := newDatabase(t, 4096)
		cfg := testConfig()
		cfg.MaxCommit = limit
		l := lead(t, st, keys, o, cfg)
		if limit == 0 && l.cfg.MaxCommit != 1<<30 {
			t.Fatalf("the commit size limit is %d, want 1 GiB", l.cfg.MaxCommit)
		}
		c := open(t, l)
		mustRun(t, c, "CREATE TABLE t(v)")
		txn, err := exec(c, "INSERT INTO t VALUES (zeroblob(60000))")
		if err != nil {
			return 0, err
		}
		info, err := st.Store.Head(context.Background(), keys.Commit(o.DB, txn))
		if err != nil {
			t.Fatal(err)
		}
		return info.Size, nil
	}
	size, err := try(0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := try(size); err != nil {
		t.Fatalf("a commit object of exactly the limit: %v", err)
	}
	if _, err := try(size - 1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("a commit object one byte above the limit: %v", err)
	}
}

// Covers: Limits and size, "The measurement counts ... SQLite's temporary
// files": they live under the leader's directory and within its budget. A
// read-only sort that would write about 300 MB of them fails with
// SQLITE_FULL and says why, the connection and the leader serve on, and the
// budget is returned when the files close.
func TestTempFileBudget(t *testing.T) {
	st, keys, o := newDatabase(t, 4096)
	cfg := testConfig()
	cfg.TempBudget = 8 << 20
	l := lead(t, st, keys, o, cfg)
	c := open(t, l)
	sort := func(rows int) error {
		_, err := c.Run(context.Background(), nil, func(db *sqlite3.Conn) error {
			_, err := query(db, fmt.Sprintf("SELECT count(*) FROM (SELECT randomblob(1000) AS x FROM generate_series(1, %d) ORDER BY x)", rows))
			return err
		})
		return err
	}
	err := sort(300000)
	if !errors.Is(err, sqlite3.FULL) || !errors.Is(err, ErrNotCommitted) || !strings.Contains(err.Error(), "temporary files") {
		t.Fatalf("a sort past the budget: %v", err)
	}
	if err := l.Err(); err != nil {
		t.Fatalf("leader: %v", err)
	}
	if used := l.tempUsed.Load(); used != 0 {
		t.Fatalf("%d bytes counted after the statement ended", used)
	}
	// A smaller sort spills too: it fails under a 1 MiB budget.
	l.cfg.TempBudget = 1 << 20
	if err := sort(5000); !errors.Is(err, sqlite3.FULL) {
		t.Fatalf("a 5 MB sort under a 1 MiB budget: %v", err)
	}
	// Four of them fit one by one in 8 MiB, only if each returns its bytes.
	l.cfg.TempBudget = 8 << 20
	for i := range 4 {
		if err := sort(5000); err != nil {
			t.Fatalf("sort %d within the budget: %v", i, err)
		}
	}
	if used := l.tempUsed.Load(); used != 0 {
		t.Fatalf("%d bytes counted after the statements ended", used)
	}
}

// Covers: Limits and size, "SQLite's temporary files are bounded": they are
// files in the leader's directory, gone once their connection closes.
func TestTempFilesInLeaderDir(t *testing.T) {
	st, keys, o := newDatabase(t, 4096)
	l := lead(t, st, keys, o, testConfig())
	c := open(t, l)
	count := func() int {
		m, err := filepath.Glob(filepath.Join(l.dir, "temp-*"))
		if err != nil {
			t.Fatal(err)
		}
		return len(m)
	}
	var during int
	if _, err := c.Run(context.Background(), nil, func(db *sqlite3.Conn) error {
		err := db.Exec("CREATE TEMP TABLE x AS SELECT randomblob(1000) AS v FROM generate_series(1, 5000)")
		during = count()
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if during == 0 {
		t.Fatal("no temporary file in the leader's directory while a temporary table exists")
	}
	if err := c.Close(); err != nil {
		t.Fatal(err)
	}
	if n := count(); n != 0 {
		t.Fatalf("%d temporary files left after their connection closed", n)
	}
}

// Covers: Limits and size, "SQLite's temporary files are bounded", by "one
// byte budget for the whole leader": two connections' temporary tables that
// each fit the budget do not fit it together.
func TestTempBudgetIsLeaderWide(t *testing.T) {
	st, keys, o := newDatabase(t, 4096)
	cfg := testConfig()
	cfg.TempBudget = 8 << 20
	l := lead(t, st, keys, o, cfg)
	temp := func(c *Conn) error {
		_, err := c.Run(context.Background(), nil, func(db *sqlite3.Conn) error {
			return db.Exec("CREATE TEMP TABLE x AS SELECT randomblob(1000) AS v FROM generate_series(1, 5000)")
		})
		return err
	}
	if err := temp(open(t, l)); err != nil {
		t.Fatalf("the first connection's temporary table: %v", err)
	}
	if err := temp(open(t, l)); !errors.Is(err, sqlite3.FULL) {
		t.Fatalf("the second connection's temporary table, past the budget in all: %v", err)
	}
}
