package server

import (
	"context"
	"fmt"
	"io/fs"
	"net/http"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/ncruces/go-sqlite3"
)

// tempChan sends sequenced requests on one channel.
type tempChan struct {
	e       *env
	tok     string
	subject string
	seq     int64
}

func (c *tempChan) send(t *testing.T, op, sql string, extra ...any) answer {
	t.Helper()
	for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
		body := ex(c.tok, c.seq+1, sql, extra...)
		if op != "execute" {
			body = fmt.Sprintf(`{"channel":%q,"seq":%d,"op":%q}`, c.tok, c.seq+1, op)
		}
		a := c.e.post(t, "channel", c.subject, body)
		if a.status != http.StatusServiceUnavailable || time.Now().After(deadline) {
			c.seq++
			return a
		}
	}
}

func (c *tempChan) ok(t *testing.T, op, sql string) answer {
	t.Helper()
	a := c.send(t, op, sql)
	if a.done() == nil {
		t.Fatalf("%s %s: %d %v", op, sql, a.status, a.frames)
	}
	return a
}

func (c *tempChan) gone(t *testing.T, sql string) {
	t.Helper()
	if a := c.send(t, "execute", sql); a.code() != "sql_error" || !strings.Contains(fmt.Sprint(a.err()["message"]), "no such table") {
		t.Fatalf("%s: %d %v, want no such table", sql, a.status, a.frames)
	}
}

// useTemp checks, in c's open transaction, that a temporary table and a
// temporary trigger on the main table t work, and that they and a sort that
// spill SQLite's page cache use no file.
func (c *tempChan) useTemp(t *testing.T) {
	t.Helper()
	c.ok(t, "execute", "CREATE TEMP TABLE tt (a)")
	c.ok(t, "execute", "CREATE TEMP TRIGGER tr AFTER INSERT ON main.t BEGIN INSERT INTO tt VALUES (new.a); END")
	c.ok(t, "execute", "INSERT INTO t VALUES ('seen')")
	if a := c.ok(t, "execute", "SELECT a FROM tt"); strings.Join(a.rows(), "") != `["seen"]` {
		t.Fatalf("the temporary trigger wrote %v", a.rows())
	}
	c.ok(t, "execute", "INSERT INTO tt SELECT randomblob(4000) FROM generate_series(1, 2000)")
	c.ok(t, "execute", "SELECT length(a) FROM tt ORDER BY a LIMIT 1")
	c.e.s.chMu.Lock()
	pc := c.e.s.dbs["d"].chans.chans[c.tok].tx.c
	c.e.s.chMu.Unlock()
	if _, err := pc.ec.Run(context.Background(), nil, func(*sqlite3.Conn) error {
		return pc.pc.Privileged(func(db *sqlite3.Conn) error {
			if got := pragma(t, db, "temp_store"); got != "2" {
				t.Errorf("temp_store is %s in a write transaction, want 2 (memory)", got)
			}
			return nil
		})
	}); err != nil {
		t.Fatal(err)
	}
	if err := filepath.WalkDir(c.e.s.dir, func(path string, _ fs.DirEntry, err error) error {
		if err == nil && strings.HasPrefix(filepath.Base(path), "temp-") {
			t.Errorf("a temporary file %s", path)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

// A write changes temp_store around its BEGIN, which drops temporary
// objects, or fails if there are any in a transaction. No client can meet
// that: every write transaction and autocommit write begins on a fresh
// connection, which closes when it ends (writeConn; ADR 0005 decision 6).
// So a temporary object lives until its write transaction ends.
func TestTempObjectsOnWriteChannel(t *testing.T) {
	e, _ := newChanEnv(t, nil)
	c := &tempChan{e: e, tok: e.open(t, "writer"), subject: "writer"}
	c.ok(t, "execute", "CREATE TABLE t (a)")

	// Outside a transaction: gone with the connection of its autocommit write.
	c.ok(t, "execute", "CREATE TEMP TABLE tt (a)")
	c.gone(t, "INSERT INTO tt VALUES (1)")
	c.ok(t, "begin", "")
	c.gone(t, "SELECT * FROM tt")

	// Inside one: they work until its end, and the next one makes its own.
	c.useTemp(t)
	c.ok(t, "commit", "")
	c.ok(t, "begin", "")
	c.gone(t, "SELECT * FROM tt")
	c.useTemp(t)
	c.ok(t, "rollback", "")
	c.ok(t, "begin", "")
	c.useTemp(t)
	c.ok(t, "commit", "")
	if got := e.count(t, "SELECT count(*) FROM t"); !strings.Contains(got, "2") {
		t.Fatalf("%s rows committed, want 2", got)
	}
}

// A BEGIN IMMEDIATE that fails leaves temp_store = FILE on its connection,
// which closes: no later request sees it.
func TestTempStoreAfterFailedBegin(t *testing.T) {
	e, _ := newChanEnv(t, func(e *env) { e.s.engine.WALBound = 64 << 10 })
	c := &tempChan{e: e, tok: e.open(t, "writer"), subject: "writer"}
	c.ok(t, "execute", "CREATE TABLE t (a)")
	after := func(what string) {
		t.Helper()
		e.settled(t)
		e.s.pool.mu.Lock()
		open, idle := e.s.pool.open, len(e.s.pool.idle)
		e.s.pool.mu.Unlock()
		if open != idle {
			t.Errorf("%s: %d connections open, %d of them idle: the write's did not close", what, open, idle)
		}
		for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			a := e.post(t, "query", "reader", q("SELECT 1"))
			if a.done() != nil {
				break
			}
			if a.code() != "maintenance" || time.Now().After(deadline) {
				t.Fatalf("%s: a query after it: %d %v", what, a.status, a.frames)
			}
		}
		e.pooled(t, func(db *sqlite3.Conn) error {
			if got := pragma(t, db, "temp_store"); got != "2" {
				t.Errorf("%s: temp_store is %s on a pooled connection, want 2", what, got)
			}
			return nil
		})
		c.ok(t, "begin", "")
		c.useTemp(t)
		c.ok(t, "rollback", "")
	}

	// Busy: another connection holds SQLite's write lock.
	other, err := e.leader(t).Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = other.Close() }()
	lock := func(sql string) {
		t.Helper()
		if _, err := other.Run(context.Background(), nil, func(db *sqlite3.Conn) error { return db.Exec(sql) }); err != nil {
			t.Fatal(err)
		}
	}
	lock("BEGIN IMMEDIATE")
	if a := c.send(t, "execute", "INSERT INTO t VALUES (1)", "timeout_ms", 300); a.done() != nil || a.err()["not_executed"] != true {
		t.Fatalf("a write against a held lock: %d %v", a.status, a.frames)
	}
	lock("ROLLBACK")
	after("busy")

	// Maintenance.
	refused := false
	for i := 0; !refused; i++ {
		a := c.send(t, "execute", "INSERT INTO t VALUES (randomblob(4000))")
		if refused = a.code() == "maintenance"; !refused && a.done() == nil || i > 200 {
			t.Fatalf("write %d: %d %v, want maintenance", i, a.status, a.frames)
		}
	}
	after("maintenance")
}

// A read-only channel begins its transactions without the change.
func TestTempStoreOnReadOnlyChannel(t *testing.T) {
	e, _ := newChanEnv(t, nil)
	c := &tempChan{e: e, tok: e.openRO(t, "reader"), subject: "reader"}
	c.ok(t, "begin", "")
	if a := c.send(t, "execute", "CREATE TEMP TABLE tt (a)"); a.code() != "sql_error" {
		t.Fatalf("a temporary table on a read-only channel: %d %v", a.status, a.frames)
	}
}
