package main

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"little-db/internal/engine"
	"little-db/internal/server"
)

// TestE2EDurableHappyPath exercises the --durable flag on every write
// subcommand against a healthy server: all must succeed and the records
// must be readable afterwards.
func TestE2EDurableHappyPath(t *testing.T) {
	addr := startTestServer(t)
	mk := func(rest ...string) []string {
		return append([]string{rest[0], "--addr", addr}, rest[1:]...)
	}

	_, errb, code := invoke(mk("put", "--durable", "cfg", "on"), "")
	if code != exitOK {
		t.Fatalf("durable put: code=%d stderr=%q", code, errb)
	}

	out, errb, code := invoke(mk("get", "cfg"), "")
	if code != exitOK || out != "on" {
		t.Fatalf("get after durable put: code=%d out=%q stderr=%q", code, out, errb)
	}

	// Durable batch via stdin NDJSON. Default encoding is base64.
	ndjson := `{"op":"put","key":"Ymc=","value":"MQ=="}` + "\n" +
		`{"op":"delete","key":"Y2Zn"}` + "\n"
	_, errb, code = invoke(mk("batch", "--durable", "-"), ndjson)
	if code != exitOK {
		t.Fatalf("durable batch: code=%d stderr=%q", code, errb)
	}
	out, _, code = invoke(mk("get", "bg"), "")
	if code != exitOK || out != "1" {
		t.Fatalf("get after durable batch: code=%d out=%q", code, out)
	}

	_, errb, code = invoke(mk("delete", "--durable", "cfg"), "")
	if code != exitOK {
		t.Fatalf("durable delete: code=%d stderr=%q", code, errb)
	}
	_, _, code = invoke(mk("get", "cfg"), "")
	if code != exitNotFound {
		t.Fatalf("get after durable delete: code=%d want %d", code, exitNotFound)
	}
}

// startFailingSyncTestServer is the e2e analogue of the server package's
// fault harness: an async engine whose segment sync always fails after
// the record has reached the page cache.
func startFailingSyncTestServer(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	db, err := engine.Open(engine.Options{Dir: dir, SyncOnPut: false})
	if err != nil {
		t.Fatalf("engine.Open: %v", err)
	}
	t.Cleanup(engine.SetSegmentSyncHookForTest(func(uint32) error {
		return errors.New("injected fsync failure")
	}))
	srv := server.New(db, server.Options{
		Addr:          "127.0.0.1:0",
		ReadDeadline:  5 * time.Second,
		WriteDeadline: 5 * time.Second,
	})
	if err := srv.Bind(); err != nil {
		t.Fatalf("srv.Bind: %v", err)
	}
	addr := srv.Addr().String()
	done := make(chan error, 1)
	go func() { done <- srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(ctx); err != nil {
			t.Logf("srv.Shutdown: %v", err)
		}
		<-done
		if err := db.Close(); err != nil {
			t.Logf("db.Close: %v", err)
		}
	})
	return addr
}

// TestE2EDurableUncertainExitCode verifies the operator-facing contract
// end to end: with sync failing, a --durable write exits with the
// dedicated code 6 and a diagnostic naming the condition, while the same
// write without --durable keeps the default async semantics and exits 0.
func TestE2EDurableUncertainExitCode(t *testing.T) {
	addr := startFailingSyncTestServer(t)
	mk := func(rest ...string) []string {
		return append([]string{rest[0], "--addr", addr}, rest[1:]...)
	}

	// Default write: page-cache confirmation, unaffected by the broken
	// fsync — cache-style traffic must not pay for durability it did not
	// request.
	_, errb, code := invoke(mk("put", "cache", "x"), "")
	if code != exitOK {
		t.Fatalf("default put under fsync failure: code=%d stderr=%q", code, errb)
	}

	// Durable write: dedicated non-zero exit, never a false success.
	_, errb, code = invoke(mk("put", "--durable", "cfg", "y"), "")
	if code != exitDurabilityUncertain {
		t.Fatalf("durable put under fsync failure: code=%d want %d stderr=%q",
			code, exitDurabilityUncertain, errb)
	}
	if !strings.Contains(errb, "durability uncertain") {
		t.Fatalf("durable put stderr should name the condition, got %q", errb)
	}

	// Same distinction for batch and delete.
	ndjson := `{"op":"put","key":"Yg==","value":"MQ=="}` + "\n"
	_, errb, code = invoke(mk("batch", "--durable", "-"), ndjson)
	if code != exitDurabilityUncertain {
		t.Fatalf("durable batch: code=%d stderr=%q", code, errb)
	}
	_, errb, code = invoke(mk("delete", "--durable", "cache"), "")
	if code != exitDurabilityUncertain {
		t.Fatalf("durable delete: code=%d stderr=%q", code, errb)
	}

	// The uncertain durable write is still visible: unknown durability,
	// not a rejected write.
	out, _, code := invoke(mk("get", "cfg"), "")
	if code != exitOK || out != "y" {
		t.Fatalf("get after uncertain durable put: code=%d out=%q", code, out)
	}
}
