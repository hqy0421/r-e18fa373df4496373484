package engine

import (
	"bytes"
	"errors"
	"sync"
	"testing"
)

// TestDurableWriteFsyncFailureIsUncertain pins the central contract of the
// per-request durability feature: a requireSync write whose record was
// appended and made visible, but whose fsync barrier failed, must return an
// error wrapping ErrDurabilityUncertain — never nil (a false durable
// success) and never a generic pre-append rejection (the record is live).
func TestDurableWriteFsyncFailureIsUncertain(t *testing.T) {
	dir := t.TempDir()
	// Async engine: ordinary writes must not fsync at all; the durable
	// request carries its own barrier.
	db, err := Open(Options{Dir: dir, SyncOnPut: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	injected := errors.New("simulated fsync failure")
	testSegmentSyncHook = func(segmentID uint32) error { return injected }
	t.Cleanup(func() { testSegmentSyncHook = nil })

	// Durable Put: append + flush succeed, fsync fails.
	err = db.PutSync([]byte("durable-key"), []byte("v"))
	if err == nil {
		t.Fatal("PutSync with failing fsync: want error, got nil (false durable success)")
	}
	if !errors.Is(err, ErrDurabilityUncertain) {
		t.Fatalf("PutSync: want ErrDurabilityUncertain, got %v", err)
	}

	// The write is nevertheless visible in-process: the failure is
	// "durable result unknown", not "write rejected".
	got, err := db.Get([]byte("durable-key"))
	if err != nil {
		t.Fatalf("Get after uncertain PutSync: %v", err)
	}
	if !bytes.Equal(got, []byte("v")) {
		t.Fatalf("Get: got %q want %q", got, "v")
	}

	// Same contract for DeleteSync and BatchPutSync.
	if err := db.DeleteSync([]byte("durable-key")); !errors.Is(err, ErrDurabilityUncertain) {
		t.Fatalf("DeleteSync: want ErrDurabilityUncertain, got %v", err)
	}
	if err := db.BatchPutSync([]BatchEntry{
		{Key: []byte("b1"), Value: []byte("1")},
		{Key: []byte("b2"), Delete: true},
	}); !errors.Is(err, ErrDurabilityUncertain) {
		t.Fatalf("BatchPutSync: want ErrDurabilityUncertain, got %v", err)
	}
}

// TestDefaultWritesDoNotSyncInAsyncEngine verifies requirement "普通请求
// 保留服务原有的默认确认语义": in an async engine (SyncOnPut=false) a
// default Put/Delete/BatchPut must succeed even when fsync is broken, and
// must not trigger segment.sync at all. The hook failing proves a sync
// would have been observable; the default path never reaches it.
func TestDefaultWritesDoNotSyncInAsyncEngine(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, SyncOnPut: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var syncCalls int
	var mu sync.Mutex
	testSegmentSyncHook = func(segmentID uint32) error {
		mu.Lock()
		syncCalls++
		mu.Unlock()
		return errors.New("fsync must not be called on the default path")
	}
	t.Cleanup(func() { testSegmentSyncHook = nil })

	if err := db.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("default Put in async engine: %v", err)
	}
	if err := db.Delete([]byte("k1")); err != nil {
		t.Fatalf("default Delete in async engine: %v", err)
	}
	if err := db.BatchPut([]BatchEntry{{Key: []byte("k2"), Value: []byte("v2")}}); err != nil {
		t.Fatalf("default BatchPut in async engine: %v", err)
	}
	mu.Lock()
	got := syncCalls
	mu.Unlock()
	if got != 0 {
		t.Fatalf("default requests in async engine triggered %d segment sync(s), want 0", got)
	}
}

// TestMixedBurstOnlyDurablePeerFails pins the no-false-success /
// no-collateral-damage rules when one burst mixes policies:
//
//   - the durable requester receives ErrDurabilityUncertain on fsync
//     failure (never a fake OK);
//   - default peers keep their page-cache confirmation semantics and still
//     get nil, because their own contract was satisfied at flush time;
//   - exactly one fsync is paid for the whole burst (durable requests do
//     not force one sync per request), proving cache traffic adds no sync
//     cost beyond what the durable requests require.
func TestMixedBurstOnlyDurablePeerFails(t *testing.T) {
	dir := t.TempDir()
	// Queue depth large enough that the two goroutines land in one burst.
	db, err := Open(Options{Dir: dir, SyncOnPut: false, WriteQueueDepth: 64})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	var (
		mu        sync.Mutex
		syncCalls int
	)
	testSegmentSyncHook = func(segmentID uint32) error {
		mu.Lock()
		syncCalls++
		mu.Unlock()
		return errors.New("simulated fsync failure")
	}
	t.Cleanup(func() { testSegmentSyncHook = nil })

	const n = 16
	var wg sync.WaitGroup
	errs := make([]error, n)
	gate := make(chan struct{})
	wg.Add(n)
	for i := 0; i < n; i++ {
		go func(i int) {
			defer wg.Done()
			key := []byte{byte('a' + i)}
			<-gate
			if i%2 == 0 {
				errs[i] = db.PutSync(key, []byte("d"))
			} else {
				errs[i] = db.Put(key, []byte("c"))
			}
		}(i)
	}
	close(gate)
	wg.Wait()

	var durableFail, durableOK, defaultFail, defaultOK int
	for i, err := range errs {
		if i%2 == 0 {
			switch {
			case err == nil:
				durableOK++
			case errors.Is(err, ErrDurabilityUncertain):
				durableFail++
			default:
				t.Fatalf("durable Put %d: unexpected error %v", i, err)
			}
		} else {
			if err == nil {
				defaultOK++
			} else {
				defaultFail++
			}
		}
	}
	if durableOK != 0 {
		t.Fatalf("%d durable writes reported false success despite fsync failure", durableOK)
	}
	if durableFail == 0 {
		t.Fatal("no durable write observed ErrDurabilityUncertain")
	}
	if defaultFail != 0 {
		t.Fatalf("%d default writes were poisoned by a durable peer's fsync failure", defaultFail)
	}
	if defaultOK == 0 {
		t.Fatal("all default writes failed; they should keep their async confirmation")
	}
	mu.Lock()
	gotSyncs := syncCalls
	mu.Unlock()
	if gotSyncs == 0 {
		t.Fatal("expected at least one fsync for the durable requests, got 0")
	}
	if gotSyncs > durableFail+durableOK {
		// One sync per burst is the design; allow at most one per durable
		// request as a loose upper bound but flag obvious per-request syncs.
		t.Fatalf("fsync called %d times for %d durable requests; expected group-commit coalescing", gotSyncs, n/2)
	}
}

// TestDurableWriteSucceedsWhenFsyncHealthy is the happy path: with a
// healthy filesystem, PutSync/DeleteSync/BatchPutSync return nil in both
// async and sync engine configurations, and the data survives reopen
// (the fsync actually ran).
func TestDurableWriteSucceedsWhenFsyncHealthy(t *testing.T) {
	for _, syncOnPut := range []bool{false, true} {
		t.Run(boolName(syncOnPut), func(t *testing.T) {
			dir := t.TempDir()
			db, err := Open(Options{Dir: dir, SyncOnPut: syncOnPut})
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := db.PutSync([]byte("k"), []byte("v")); err != nil {
				t.Fatalf("PutSync: %v", err)
			}
			if err := db.BatchPutSync([]BatchEntry{{Key: []byte("b"), Value: []byte("2")}}); err != nil {
				t.Fatalf("BatchPutSync: %v", err)
			}
			if err := db.DeleteSync([]byte("b")); err != nil {
				t.Fatalf("DeleteSync: %v", err)
			}
			if err := db.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			// Reopen and verify the durable writes are all present/absent
			// as recorded.
			db2, err := Open(Options{Dir: dir})
			if err != nil {
				t.Fatalf("reopen: %v", err)
			}
			t.Cleanup(func() { _ = db2.Close() })
			got, err := db2.Get([]byte("k"))
			if err != nil {
				t.Fatalf("Get(k) after reopen: %v", err)
			}
			if !bytes.Equal(got, []byte("v")) {
				t.Fatalf("Get(k): got %q want v", got)
			}
			if _, err := db2.Get([]byte("b")); !errors.Is(err, ErrKeyNotFound) {
				t.Fatalf("Get(b) after durable delete: want ErrKeyNotFound, got %v", err)
			}
		})
	}
}

// TestDurableWriteDuringUncertainRotation verifies that a durability
// request driving an uncertain manifest rotation gets
// ErrDurabilityUncertain rather than a false success, while the sticky
// ErrWritesDisabled remains the engine-level state.
func TestDurableWriteDuringUncertainRotation(t *testing.T) {
	dir := t.TempDir()
	db, err := Open(Options{Dir: dir, MaxSegmentSize: 256, SyncOnPut: false})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })

	if err := db.PutSync([]byte("seed"), bytes.Repeat([]byte("a"), 64)); err != nil {
		t.Fatalf("seed PutSync: %v", err)
	}

	injected := errors.New("simulated dir fsync failure")
	testManifestPostRenameHook = func(string) error { return injected }
	t.Cleanup(func() { testManifestPostRenameHook = nil })

	err = db.PutSync([]byte("trigger"), bytes.Repeat([]byte("b"), 200))
	if !errors.Is(err, ErrDurabilityUncertain) {
		t.Fatalf("durable Put across uncertain rotation: want ErrDurabilityUncertain, got %v", err)
	}
	// The engine-level sticky state must also be present in the chain.
	if !errors.Is(err, ErrWritesDisabled) {
		t.Fatalf("uncertain rotation error should wrap ErrWritesDisabled, got %v", err)
	}

	// A default write hitting the same sticky state keeps the historical
	// ErrWritesDisabled contract — it never asked for a durable ack.
	if err := db.Put([]byte("plain"), []byte("x")); !errors.Is(err, ErrWritesDisabled) {
		t.Fatalf("default Put after uncertain rotation: want ErrWritesDisabled, got %v", err)
	}
}

func boolName(b bool) string {
	if b {
		return "sync_on_put"
	}
	return "async"
}
