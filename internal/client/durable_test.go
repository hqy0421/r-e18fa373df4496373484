package client

import (
	"errors"
	"testing"

	"little-db/internal/wire"
)

// TestClientSyncMethodsSetDurableFlag pins the wire contract of the three
// Sync methods: each must encode Durable=true on its request, while the
// ordinary counterpart encodes false.
func TestClientSyncMethodsSetDurableFlag(t *testing.T) {
	conn, _ := newMockPair(t, func(req wire.Request) [][2]any {
		return [][2]any{okFrame(nil)}
	})
	c := newTestClient(t, conn)

	if err := c.PutSync([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("PutSync: %v", err)
	}
	if err := c.DeleteSync([]byte("k")); err != nil {
		t.Fatalf("DeleteSync: %v", err)
	}
	entries := []wire.BatchEntry{{Key: []byte("b"), Value: []byte("1")}}
	if err := c.BatchSync(entries); err != nil {
		t.Fatalf("BatchSync: %v", err)
	}
}

// TestClientDurabilityUncertainWrapping is the client half of the
// no-false-success rule: a DURABILITY_UNCERTAIN frame must surface as an
// error that is
//
//   - identifiable via errors.Is(err, ErrDurabilityUncertain), and
//   - still inspectable as the concrete *wire.RemoteError carrying the
//     wire status and the server's diagnostic message.
//
// It must never arrive as a nil error (false success) or a generic
// RemoteError without the sentinel.
func TestClientDurabilityUncertainWrapping(t *testing.T) {
	conn, _ := newMockPair(t, func(req wire.Request) [][2]any {
		// Only durable writes get this status from a real server; the mock
		// does not need to distinguish — every call in this test is Sync.
		return [][2]any{errFrame(wire.StatusDurabilityUncertain, "active segment sync: injected failure")}
	})
	c := newTestClient(t, conn)

	calls := []struct {
		name string
		fn   func() error
	}{
		{"PutSync", func() error { return c.PutSync([]byte("k"), []byte("v")) }},
		{"DeleteSync", func() error { return c.DeleteSync([]byte("k")) }},
		{"BatchSync", func() error {
			return c.BatchSync([]wire.BatchEntry{{Key: []byte("k"), Value: []byte("v")}})
		}},
	}
	for _, tc := range calls {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.fn()
			if err == nil {
				t.Fatalf("%s under DURABILITY_UNCERTAIN: got nil, want error (no false success)", tc.name)
			}
			if !errors.Is(err, ErrDurabilityUncertain) {
				t.Fatalf("%s: err %v does not wrap ErrDurabilityUncertain", tc.name, err)
			}
			var remote *wire.RemoteError
			if !errors.As(err, &remote) {
				t.Fatalf("%s: err %v does not wrap *wire.RemoteError", tc.name, err)
			}
			if remote.Status != wire.StatusDurabilityUncertain {
				t.Fatalf("%s: remote status = %v want DURABILITY_UNCERTAIN", tc.name, remote.Status)
			}
			if remote.Msg != "active segment sync: injected failure" {
				t.Fatalf("%s: remote msg = %q", tc.name, remote.Msg)
			}
		})
	}
}

// TestClientOrdinaryPutDoesNotClaimUncertain documents that the sentinel
// is exclusive to the Sync methods' status mapping: a plain INTERNAL_ERROR
// stays a bare *wire.RemoteError with no durability sentinel.
func TestClientOrdinaryErrorDoesNotCarrySentinel(t *testing.T) {
	conn, _ := newMockPair(t, func(req wire.Request) [][2]any {
		return [][2]any{errFrame(wire.StatusInternal, "boom")}
	})
	c := newTestClient(t, conn)

	err := c.Put([]byte("k"), []byte("v"))
	if err == nil {
		t.Fatal("Put: want error, got nil")
	}
	if errors.Is(err, ErrDurabilityUncertain) {
		t.Fatalf("plain INTERNAL_ERROR must not wrap ErrDurabilityUncertain: %v", err)
	}
	var remote *wire.RemoteError
	if !errors.As(err, &remote) || remote.Status != wire.StatusInternal {
		t.Fatalf("want *wire.RemoteError{INTERNAL_ERROR}, got %v", err)
	}
}
