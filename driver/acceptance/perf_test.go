package acceptance

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Only the load generator opts into Azurite or Azure. Other acceptance
// tests always use the temporary local store, even with a prefix set.
func perfStorage(dir string) (map[string]any, error) {
	if port, ok := os.LookupEnv("SKYLITE_PERF_AZURITE_PORT"); ok && os.Getenv("SKYLITE_PERF") == "1" {
		p, err := strconv.ParseUint(port, 10, 16)
		if err != nil || p == 0 {
			return nil, errors.New("invalid Azurite port")
		}
		ep := fmt.Sprintf("http://127.0.0.1:%d/devstoreaccount1", p)
		key := filepath.Join(dir, "azurite.key")
		// Use the root module's Azure SDK to provision the emulator.
		cmd := exec.Command("go", "test", "-count=1", "-timeout=1m", "./driver/acceptance/perf_azurite_test.go")
		cmd.Dir, cmd.Stdout, cmd.Stderr = "../..", os.Stderr, os.Stderr
		cmd.Env = append(os.Environ(), "SKYLITE_PERF_AZURITE_ENDPOINT="+ep, "SKYLITE_PERF_AZURITE_KEY_FILE="+key)
		if err := cmd.Run(); err != nil {
			return nil, fmt.Errorf("creating the Azurite container: %w", err)
		}
		return map[string]any{"azure": map[string]any{
			"account": "devstoreaccount1", "container": "perf", "endpoint": ep, "shared_key_file": key,
		}}, nil
	}
	prefix := os.Getenv("SKYLITE_PERF_PREFIX")
	if os.Getenv("SKYLITE_PERF") != "1" || prefix == "" {
		return map[string]any{"localfs": map[string]any{"path": filepath.Join(dir, "store")}}, nil
	}
	u, err := url.Parse(os.Getenv("SKYLITE_TEST_AZURE_ACCOUNT_URL"))
	if err != nil || u.Host == "" {
		return nil, errors.New("SKYLITE_PERF_PREFIX needs SKYLITE_TEST_AZURE_ACCOUNT_URL, https://<account>.blob.core.windows.net/")
	}
	account, _, _ := strings.Cut(u.Host, ".")
	// Never serve an existing database, even if the caller reuses a prefix.
	return map[string]any{"prefix": prefix + "/" + rand.Text(), "azure": map[string]any{
		"account": account, "container": os.Getenv("SKYLITE_PERF_CONTAINER"), "endpoint": "https://" + u.Host, "entra": true,
	}}, nil
}

func pct(d []time.Duration, p float64) time.Duration {
	if len(d) == 0 {
		return 0
	}
	return d[min(len(d)-1, int(float64(len(d))*p))]
}

func report(t *testing.T, name string, lat []time.Duration, elapsed time.Duration, errs int64) {
	sort.Slice(lat, func(i, j int) bool { return lat[i] < lat[j] })
	t.Logf("PERF %-34s n=%-6d err=%-3d ops/s=%-8.1f p50=%-8v p95=%-8v p99=%-8v max=%v",
		name, len(lat), errs, float64(len(lat))/elapsed.Seconds(),
		pct(lat, .50).Round(100*time.Microsecond), pct(lat, .95).Round(100*time.Microsecond),
		pct(lat, .99).Round(100*time.Microsecond), pct(lat, 1).Round(100*time.Microsecond))
}

// run calls op from workers goroutines for dur, or n times in total if n > 0.
// On failure, drain in-flight calls and report the phase before failing it.
func run(t *testing.T, name string, workers int, dur time.Duration, n int64, op func(ctx context.Context, w int, i int64) error) {
	var (
		mu   sync.Mutex
		lat  []time.Duration
		errs atomic.Int64
		next atomic.Int64
		wg   sync.WaitGroup
	)
	stop := time.Now().Add(dur)
	start := time.Now()
	for w := range workers {
		wg.Go(func() {
			var mine []time.Duration
			for errs.Load() == 0 {
				i := next.Add(1)
				if (n > 0 && i > n) || (n == 0 && time.Now().After(stop)) {
					break
				}
				ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
				t0 := time.Now()
				err := op(ctx, w, i)
				elapsed := time.Since(t0)
				cancel()
				if err != nil {
					if errs.Add(1) <= 3 {
						t.Logf("%s: %v", name, err)
					}
					break
				}
				mine = append(mine, elapsed)
			}
			mu.Lock()
			lat = append(lat, mine...)
			mu.Unlock()
		})
	}
	wg.Wait()
	report(t, name, lat, time.Since(start), errs.Load())
	if errs.Load() != 0 || len(lat) == 0 {
		t.Fatalf("%s: %d successes, %d errors", name, len(lat), errs.Load())
	}
}

func TestPerf(t *testing.T) {
	if os.Getenv("SKYLITE_PERF") != "1" {
		t.Skip("SKYLITE_PERF is not 1")
	}
	db := open()
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(128)
	db.SetMaxIdleConns(128)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	_, err := db.ExecContext(ctx, `CREATE TABLE kv (id INTEGER PRIMARY KEY, w INTEGER, v BLOB)`)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 256)
	_, _ = rand.Read(payload)

	var id atomic.Int64
	insert := func(ctx context.Context, w int, _ int64) error {
		_, err := db.ExecContext(ctx, `INSERT INTO kv (id, w, v) VALUES (?, ?, ?)`, id.Add(1), w, payload)
		return err
	}
	run(t, "autocommit insert, 1 worker", 1, 0, 200, insert)
	for _, w := range []int{4, 16, 64} {
		run(t, fmt.Sprintf("autocommit insert, %d workers", w), w, 15*time.Second, 0, insert)
	}

	// One SQL statement is one commit, even with many rows. Keep this
	// separate from sequential statements in an explicit transaction.
	for _, n := range []int{100, 256} {
		query := "INSERT INTO kv (id, w, v) VALUES " + strings.TrimSuffix(strings.Repeat("(?, ?, ?),", n), ",")
		args := make([]any, 3*n)
		run(t, fmt.Sprintf("multi-row insert, %d rows", n), 1, 0, 100, func(ctx context.Context, w int, _ int64) error {
			for i := range n {
				args[3*i], args[3*i+1], args[3*i+2] = id.Add(1), w, payload
			}
			result, err := db.ExecContext(ctx, query, args...)
			if err != nil {
				return err
			}
			affected, err := result.RowsAffected()
			if err == nil && affected != int64(n) {
				return fmt.Errorf("insert affected %d rows, want %d", affected, n)
			}
			return err
		})
	}

	txn := func(rows int) func(ctx context.Context, w int, _ int64) error {
		return func(ctx context.Context, w int, _ int64) error {
			tx, err := db.BeginTx(ctx, nil)
			if err != nil {
				return err
			}
			for range rows {
				if _, err := tx.ExecContext(ctx, `INSERT INTO kv (id, w, v) VALUES (?, ?, ?)`, id.Add(1), w, payload); err != nil {
					_ = tx.Rollback()
					return err
				}
			}
			return tx.Commit()
		}
	}
	run(t, "txn of 100 inserts, 1 worker", 1, 0, 30, txn(100))
	run(t, "txn of 100 inserts, 8 workers", 8, 15*time.Second, 0, txn(100))

	smallRows := id.Load()
	big := make([]byte, 512<<10)
	_, _ = rand.Read(big)
	bulk := func(ctx context.Context, w int, _ int64) error {
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		for range 16 {
			if _, err := tx.ExecContext(ctx, `INSERT INTO kv (id, w, v) VALUES (?, ?, ?)`, id.Add(1), w, big); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
		return tx.Commit()
	}
	run(t, "txn of 16 x 512 KiB rows (8 MiB)", 1, 0, 5, bulk)

	var rows int64
	ctx, cancel = context.WithTimeout(t.Context(), time.Minute)
	err = db.QueryRowContext(ctx, `SELECT count(*) FROM kv`).Scan(&rows)
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	maxID := id.Load()
	if rows != maxID {
		t.Fatalf("rows in kv: got %d, want %d", rows, maxID)
	}
	t.Logf("PERF rows in kv: %d", rows)
	read := func(ctx context.Context, _ int, i int64) error {
		var w int
		return db.QueryRowContext(ctx, `SELECT w FROM kv WHERE id = ?`, 1+(i*7919)%maxID).Scan(&w)
	}
	run(t, "point select, 1 worker", 1, 0, 1000, read)
	for _, w := range []int{16, 32, 64} {
		run(t, fmt.Sprintf("point select, %d workers", w), w, 10*time.Second, 0, read)
	}
	scan := func(ctx context.Context, _ int, _ int64) error {
		var n, s int64
		err := db.QueryRowContext(ctx, `SELECT count(*), sum(length(v)) FROM kv`).Scan(&n, &s)
		want := smallRows*int64(len(payload)) + (maxID-smallRows)*int64(len(big))
		if err == nil && (n != maxID || s != want) {
			return fmt.Errorf("scan got %d rows and %d bytes, want %d and %d", n, s, maxID, want)
		}
		return err
	}
	run(t, "full scan count+sum(length), 1 worker", 1, 0, 20, scan)
}
