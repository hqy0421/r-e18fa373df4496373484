package server

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"testing"
	"time"

	"little-db/internal/engine"
	"little-db/internal/wire"
)

func dialDurable(t *testing.T, addr string) net.Conn {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

// startFaultyServer opens an async engine with the segment-sync hook
// installed (fsync fails after every successful append/flush) and wraps it
// in a Server on a random port. The hook and the whole stack are torn down
// via t.Cleanup.
func startFaultyServer(t *testing.T) *Server {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	db, err := engine.Open(engine.Options{Dir: dir, SyncOnPut: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(engine.SetSegmentSyncHookForTest(func(uint32) error {
		return errors.New("injected fsync failure")
	}))
	srv := New(db, Options{
		Addr:          "127.0.0.1:0",
		ReadDeadline:  5 * time.Second,
		WriteDeadline: 5 * time.Second,
	})
	if err := srv.Bind(); err != nil {
		t.Fatalf("Bind: %v", err)
	}
	go func() { _ = srv.Serve() }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
		_ = db.Close()
	})
	return srv
}

// TestDurableWriteHappyPath verifies end-to-end durable PUT/DELETE/BATCH on
// a healthy engine returns OK over the wire.
func TestDurableWriteHappyPath(t *testing.T) {
	_, addr := startServer(t, nil)
	conn := dial(t, addr)

	st, _ := roundTrip(t, conn, &wire.PutRequest{Durable: true, Key: []byte("k"), Value: []byte("v")})
	if st != wire.StatusOK {
		t.Fatalf("durable PUT: got %v want OK", st)
	}
	st, _ = roundTrip(t, conn, &wire.BatchRequest{Durable: true, Entries: []wire.BatchEntry{
		{Key: []byte("b"), Value: []byte("1")},
	}})
	if st != wire.StatusOK {
		t.Fatalf("durable BATCH: got %v want OK", st)
	}
	st, _ = roundTrip(t, conn, &wire.DeleteRequest{Durable: true, Key: []byte("b")})
	if st != wire.StatusOK {
		t.Fatalf("durable DELETE: got %v want OK", st)
	}
}

// TestDurableVsDefaultOnFailingFsync is the end-to-end version of the
// no-false-success rule. With the segment fsync failing:
//
//   - durable requests come back DURABILITY_UNCERTAIN, never OK, for every
//     write shape (PUT/BATCH/DELETE);
//   - default requests keep the engine's async confirmation and still get
//     OK, because their contract is page-cache visibility which succeeded.
func TestDurableVsDefaultOnFailingFsync(t *testing.T) {
	srv := startFaultyServer(t)
	conn := dialDurable(t, srv.Addr().String())

	// Default PUT: page-cache confirmation only, must stay OK despite the
	// broken fsync — cache traffic is not forced into syncing.
	st, body := roundTrip(t, conn, &wire.PutRequest{Durable: false, Key: []byte("cache"), Value: []byte("x")})
	if st != wire.StatusOK {
		t.Fatalf("default PUT under fsync failure: got %v want OK (body=%x)", st, body)
	}

	// Durable PUT: must be DURABILITY_UNCERTAIN, never OK.
	st, body = roundTrip(t, conn, &wire.PutRequest{Durable: true, Key: []byte("cfg"), Value: []byte("y")})
	if st != wire.StatusDurabilityUncertain {
		t.Fatalf("durable PUT under fsync failure: got %v want DURABILITY_UNCERTAIN", st)
	}
	msg, derr := wire.DecodeError(body)
	if derr != nil {
		t.Fatalf("DecodeError: %v", derr)
	}
	if msg == "" {
		t.Fatal("DURABILITY_UNCERTAIN frame should carry a diagnostic message")
	}

	// No false durable success for the other write shapes either.
	st, _ = roundTrip(t, conn, &wire.BatchRequest{Durable: true, Entries: []wire.BatchEntry{
		{Key: []byte("bc"), Value: []byte("1")},
	}})
	if st != wire.StatusDurabilityUncertain {
		t.Fatalf("durable BATCH: got %v want DURABILITY_UNCERTAIN", st)
	}
	st, _ = roundTrip(t, conn, &wire.DeleteRequest{Durable: true, Key: []byte("cfg")})
	if st != wire.StatusDurabilityUncertain {
		t.Fatalf("durable DELETE: got %v want DURABILITY_UNCERTAIN", st)
	}

	// The default counterparts stay OK.
	st, _ = roundTrip(t, conn, &wire.BatchRequest{Durable: false, Entries: []wire.BatchEntry{
		{Key: []byte("bc2"), Value: []byte("2")},
	}})
	if st != wire.StatusOK {
		t.Fatalf("default BATCH: got %v want OK", st)
	}
	st, _ = roundTrip(t, conn, &wire.DeleteRequest{Durable: false, Key: []byte("cache")})
	if st != wire.StatusOK {
		t.Fatalf("default DELETE: got %v want OK", st)
	}

	// The uncertain durable writes are nevertheless visible in the page
	// cache: the semantics are "durable result unknown", not "write
	// rejected". Use "bc" (durable BATCH above) — "cfg" was subsequently
	// deleted, and the delete's keydir effect also applies despite its own
	// uncertain barrier.
	st, body = roundTrip(t, conn, &wire.GetRequest{Key: []byte("bc")})
	if st != wire.StatusOK {
		t.Fatalf("GET(bc): got %v want OK", st)
	}
	val, err := wire.DecodeGetOK(body)
	if err != nil {
		t.Fatalf("DecodeGetOK: %v", err)
	}
	if string(val) != "1" {
		t.Fatalf("GET(bc) = %q want 1", val)
	}

	// And the delete did take effect in the keydir despite being uncertain.
	st, _ = roundTrip(t, conn, &wire.GetRequest{Key: []byte("cfg")})
	if st != wire.StatusNotFound {
		t.Fatalf("GET(cfg) after uncertain delete: got %v want NOT_FOUND", st)
	}
}

// TestReservedFlagRejectedOverWire confirms the server maps an undefined
// flag bit to BAD_REQUEST and keeps the connection alive.
func TestReservedFlagRejectedOverWire(t *testing.T) {
	_, addr := startServer(t, nil)
	conn := dial(t, addr)

	// Hand-build a PUT frame with reserved flag bit 0x02.
	body := []byte{
		0x02, // flags
		0, 0, 0, 1, 'k',
		0, 0, 0, 0,
	}
	sendFrame(t, conn, uint8(wire.OpPut), body)
	_ = conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	tag, _, err := wire.ReadFrame(conn)
	if err != nil {
		t.Fatalf("ReadFrame: %v", err)
	}
	if wire.Status(tag) != wire.StatusBadRequest {
		t.Fatalf("reserved flags: got %v want BAD_REQUEST", wire.Status(tag))
	}

	// Connection still healthy.
	st, _ := roundTrip(t, conn, &wire.PingRequest{})
	if st != wire.StatusOK {
		t.Fatalf("PING after bad flags: got %v want OK", st)
	}
}
